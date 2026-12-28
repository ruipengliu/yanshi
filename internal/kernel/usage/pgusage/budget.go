package pgusage

import (
	"context"
	"errors"
	"maps"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
)

type Budgets struct{ Pool *pgxpool.Pool }

var _ usage.BudgetStore = Budgets{}

const budgetSelect = `SELECT root_session_id, limits_json, consumed_json, reserved_json, created_at, updated_at
	FROM execution_budgets WHERE business_line=$1 AND end_user=$2 AND root_exec_id=$3`

const reservationSelect = `SELECT dimension, session_id, reserved_amount, settled_amount, state, created_at, updated_at, proposal_origin
	FROM budget_reservations WHERE business_line=$1 AND end_user=$2 AND root_exec_id=$3 AND effect_id=$4`

func scanBudget(k usage.BudgetKey, row pgx.Row) (usage.ExecutionBudget, error) {
	b := usage.ExecutionBudget{BudgetKey: k}
	err := row.Scan(&b.RootSessionID, &b.Limits, &b.Consumed, &b.Reserved, &b.CreatedAt, &b.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		err = usage.ErrBudgetNotFound
	}
	b.CreatedAt, b.UpdatedAt = b.CreatedAt.UTC(), b.UpdatedAt.UTC()
	return b, err
}

func scanReservation(k usage.BudgetReservationKey, row pgx.Row) (usage.BudgetReservation, error) {
	r := usage.BudgetReservation{BudgetReservationKey: k}
	err := row.Scan(&r.Dimension, &r.SessionID, &r.ReservedAmount, &r.SettledAmount, &r.State, &r.CreatedAt, &r.UpdatedAt, &r.Origin)
	if errors.Is(err, pgx.ErrNoRows) {
		err = usage.ErrBudgetNotFound
	}
	r.CreatedAt, r.UpdatedAt = r.CreatedAt.UTC(), r.UpdatedAt.UTC()
	return r, err
}

func (s Budgets) InitBudget(ctx context.Context, bl, eu, root, sid string, limits map[string]int64, at time.Time) error {
	k := usage.BudgetKey{BusinessLine: bl, EndUser: eu, RootExecID: root}
	b, err := usage.NewExecutionBudget(k, sid, limits, at)
	if err != nil {
		return err
	}
	if err := txscope.RequireOutside(ctx); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO execution_budgets
			(business_line,end_user,root_exec_id,root_session_id,limits_json,consumed_json,reserved_json,created_at,updated_at)
			VALUES ($1,$2,$3,$4,$5,'{}','{}',$6,$6) ON CONFLICT DO NOTHING`, bl, eu, root, sid, b.Limits, b.CreatedAt)
		if err != nil || tag.RowsAffected() == 1 {
			return err
		}
		old, err := scanBudget(k, tx.QueryRow(ctx, budgetSelect+" FOR UPDATE", bl, eu, root))
		if err == nil && (old.RootSessionID != sid || !maps.Equal(old.Limits, b.Limits)) {
			return usage.ErrBudgetConflict
		}
		return err
	})
}

func (s Budgets) GetBudget(ctx context.Context, bl, eu, root string) (usage.ExecutionBudget, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return usage.ExecutionBudget{}, err
	}
	k := usage.BudgetKey{BusinessLine: bl, EndUser: eu, RootExecID: root}
	slot := pg.UserSlotArg(eu)
	if slot < 0 {
		return scanBudget(k, s.Pool.QueryRow(ctx, budgetSelect, bl, eu, root))
	}
	var batch pgx.Batch
	var fenced bool
	var out usage.ExecutionBudget
	var scanErr error
	batch.Queue(`SELECT NOT EXISTS (SELECT 1 FROM slot_fences WHERE slot = $1 AND state <> 'fenced')`, slot).QueryRow(func(row pgx.Row) error {
		return row.Scan(&fenced)
	})
	batch.Queue(budgetSelect, bl, eu, root).QueryRow(func(row pgx.Row) error {
		out, scanErr = scanBudget(k, row)
		if errors.Is(scanErr, usage.ErrBudgetNotFound) {
			return nil
		}
		return scanErr
	})
	if err := s.Pool.SendBatch(ctx, &batch).Close(); err != nil {
		return usage.ExecutionBudget{}, err
	}
	if fenced {
		return usage.ExecutionBudget{}, shard.ErrSlotFenced
	}
	return out, scanErr
}

func (s Budgets) GetReservation(ctx context.Context, k usage.BudgetReservationKey) (usage.BudgetReservation, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return usage.BudgetReservation{}, err
	}
	slot := pg.UserSlotArg(k.EndUser)
	if slot < 0 {
		return scanReservation(k, s.Pool.QueryRow(ctx, reservationSelect+" AND dimension=$5",
			k.BusinessLine, k.EndUser, k.RootExecID, k.EffectID, k.Dimension))
	}
	var batch pgx.Batch
	var fenced bool
	var out usage.BudgetReservation
	var scanErr error
	batch.Queue(`SELECT NOT EXISTS (SELECT 1 FROM slot_fences WHERE slot = $1 AND state <> 'fenced')`, slot).QueryRow(func(row pgx.Row) error {
		return row.Scan(&fenced)
	})
	batch.Queue(reservationSelect+" AND dimension=$5", k.BusinessLine, k.EndUser, k.RootExecID, k.EffectID, k.Dimension).QueryRow(func(row pgx.Row) error {
		out, scanErr = scanReservation(k, row)
		if errors.Is(scanErr, usage.ErrBudgetNotFound) {
			return nil
		}
		return scanErr
	})
	if err := s.Pool.SendBatch(ctx, &batch).Close(); err != nil {
		return usage.BudgetReservation{}, err
	}
	if fenced {
		return usage.BudgetReservation{}, shard.ErrSlotFenced
	}
	return out, scanErr
}

func (s Budgets) ListReservations(ctx context.Context, k usage.BudgetKey, effectID string) ([]usage.BudgetReservation, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return nil, err
	}
	rows, err := s.Pool.Query(ctx, reservationSelect+` AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced') ORDER BY dimension`,
		k.BusinessLine, k.EndUser, k.RootExecID, effectID)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (usage.BudgetReservation, error) {
		return scanReservation(usage.BudgetReservationKey{BudgetKey: k, EffectID: effectID}, row)
	})
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		if err := pg.CheckUserSlotFence(ctx, s.Pool, k.EndUser); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s Budgets) Reserve(ctx context.Context, req usage.BudgetReserveRequest) (usage.BudgetReservation, error) {
	rows, err := s.ReserveBatch(ctx, []usage.BudgetReserveRequest{req})
	if err != nil {
		return usage.BudgetReservation{}, err
	}
	return rows[0], nil
}

func (s Budgets) ReserveBatch(ctx context.Context, reqs []usage.BudgetReserveRequest) ([]usage.BudgetReservation, error) {
	if err := usage.ValidateBudgetBatch(reqs); err != nil {
		return nil, err
	}
	rows := make([]usage.BudgetReservation, 0, len(reqs))
	err := s.withBudget(ctx, reqs[0].BudgetKey, func(tx pgx.Tx, b *usage.ExecutionBudget) (bool, error) {
		changed := false
		for _, req := range reqs {
			prior, err := lockReservation(ctx, tx, req.BudgetReservationKey)
			if err != nil && !errors.Is(err, usage.ErrBudgetNotFound) {
				return false, err
			}
			r, err := b.Reserve(req, prior)
			if err != nil {
				return false, err
			}
			if prior.State == "" {
				_, err := tx.Exec(ctx, `INSERT INTO budget_reservations
					(business_line,end_user,root_exec_id,effect_id,dimension,session_id,reserved_amount,state,created_at,updated_at,proposal_origin,next_check_at)
					VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9,$10,$9)`, r.BusinessLine, r.EndUser, r.RootExecID, r.EffectID,
					r.Dimension, r.SessionID, r.ReservedAmount, r.State, r.CreatedAt, r.Origin)
				if err != nil {
					return false, err
				}
				changed = true
			}
			rows = append(rows, r)
		}
		return changed, nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func lockReservation(ctx context.Context, tx pgx.Tx, k usage.BudgetReservationKey) (usage.BudgetReservation, error) {
	return scanReservation(k, tx.QueryRow(ctx, reservationSelect+" AND dimension=$5 FOR UPDATE",
		k.BusinessLine, k.EndUser, k.RootExecID, k.EffectID, k.Dimension))
}

func (s Budgets) withBudget(ctx context.Context, k usage.BudgetKey, fn func(pgx.Tx, *usage.ExecutionBudget) (bool, error)) error {
	if err := txscope.RequireOutside(ctx); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		b, err := scanBudget(k, tx.QueryRow(ctx, budgetSelect+" FOR UPDATE", k.BusinessLine, k.EndUser, k.RootExecID))
		if err != nil {
			return err
		}
		changed, err := fn(tx, &b)
		if err != nil || !changed {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE execution_budgets SET consumed_json=$4,reserved_json=$5,updated_at=$6
			WHERE business_line=$1 AND end_user=$2 AND root_exec_id=$3`,
			k.BusinessLine, k.EndUser, k.RootExecID, b.Consumed, b.Reserved, b.UpdatedAt)
		return err
	})
}

func (s Budgets) transition(ctx context.Context, k usage.BudgetReservationKey, next usage.ReservationState, actual int64, at time.Time) (usage.BudgetReservation, error) {
	var r usage.BudgetReservation
	err := s.withBudget(ctx, k.BudgetKey, func(tx pgx.Tx, b *usage.ExecutionBudget) (bool, error) {
		prior, err := lockReservation(ctx, tx, k)
		if err != nil {
			return false, err
		}
		r, err = b.Transition(prior, next, actual, at)
		if err != nil || r.State == prior.State {
			return false, err
		}
		_, err = tx.Exec(ctx, `UPDATE budget_reservations SET state=$6,settled_amount=$7,updated_at=$8
			WHERE business_line=$1 AND end_user=$2 AND root_exec_id=$3 AND effect_id=$4 AND dimension=$5`,
			k.BusinessLine, k.EndUser, k.RootExecID, k.EffectID, k.Dimension, r.State, r.SettledAmount, r.UpdatedAt)
		return err == nil, err
	})
	return r, err
}

func (s Budgets) Settle(ctx context.Context, k usage.BudgetReservationKey, actual int64, at time.Time) (usage.BudgetReservation, error) {
	return s.transition(ctx, k, usage.BudgetSettled, actual, at)
}

func (s Budgets) ReleaseUnstarted(ctx context.Context, k usage.BudgetReservationKey, at time.Time) (usage.BudgetReservation, error) {
	return s.transition(ctx, k, usage.BudgetReleasedUnstarted, 0, at)
}

func (s Budgets) MarkUnknown(ctx context.Context, k usage.BudgetReservationKey, at time.Time) (usage.BudgetReservation, error) {
	return s.transition(ctx, k, usage.BudgetUnknownHeld, 0, at)
}

func (s Budgets) DeleteEndUser(ctx context.Context, bl, eu string) error {
	// 同一 EndUser 的宽限期清扫可以沿用删除屏障事务。
	_, err := pg.Exec(ctx, s.Pool, `DELETE FROM execution_budgets WHERE end_user=$1 AND business_line=$2`, eu, bl)
	return err
}

func (s Budgets) DeleteSessionForEndUser(ctx context.Context, eu, sid string) error {
	if err := txscope.RequireOutside(ctx); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM execution_budgets WHERE end_user=$1 AND root_session_id=$2`, eu, sid); err != nil {
			return err
		}
		// 子 Session 擦除行中的标识后，根预算仍保留已有占用或消耗。
		_, err := tx.Exec(ctx, `DELETE FROM budget_reservations WHERE end_user=$1 AND session_id=$2`, eu, sid)
		return err
	})
}

func (s Budgets) HasSessionForEndUser(ctx context.Context, eu, sid string) (bool, error) {
	return s.exists(ctx, `SELECT EXISTS(SELECT 1 FROM execution_budgets WHERE end_user=$1 AND root_session_id=$2)
		OR EXISTS(SELECT 1 FROM budget_reservations WHERE end_user=$1 AND session_id=$2)`, eu, sid)
}

func (s Budgets) HasEndUser(ctx context.Context, bl, eu string) (bool, error) {
	return s.exists(ctx, `SELECT EXISTS(SELECT 1 FROM execution_budgets WHERE end_user=$1 AND business_line=$2)`, eu, bl)
}

func (s Budgets) exists(ctx context.Context, sql, eu, value string) (bool, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return false, err
	}
	var exists bool
	err := s.Pool.QueryRow(ctx, sql, eu, value).Scan(&exists)
	return exists, err
}

const openColumns = `r.business_line,r.end_user,r.root_exec_id,r.effect_id,r.dimension,r.session_id,
 r.reserved_amount,r.settled_amount,r.state,r.created_at,r.updated_at,r.proposal_origin`

func collectOpen(rows pgx.Rows, err error) ([]usage.BudgetReservation, error) {
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (usage.BudgetReservation, error) {
		var r usage.BudgetReservation
		err := row.Scan(&r.BusinessLine, &r.EndUser, &r.RootExecID, &r.EffectID, &r.Dimension, &r.SessionID, &r.ReservedAmount, &r.SettledAmount, &r.State, &r.CreatedAt, &r.UpdatedAt, &r.Origin)
		r.CreatedAt, r.UpdatedAt = r.CreatedAt.UTC(), r.UpdatedAt.UTC()
		return r, err
	})
}

func (s Budgets) OpenReservations(ctx context.Context, k usage.BudgetKey) ([]usage.BudgetReservation, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return nil, err
	}
	return collectOpen(s.Pool.Query(ctx, `SELECT `+openColumns+` FROM budget_reservations r
WHERE business_line=$1 AND end_user=$2 AND root_exec_id=$3 AND state IN ('reserved','unknown_held')
AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced')
ORDER BY effect_id,dimension`, k.BusinessLine, k.EndUser, k.RootExecID))
}

func (s Budgets) ClaimBudgetChecks(ctx context.Context, now time.Time, limit int) ([]usage.BudgetReservation, error) {
	if limit <= 0 {
		return nil, usage.ErrBudgetConflict
	}
	if err := txscope.RequireOutside(ctx); err != nil {
		return nil, err
	}
	return collectOpen(s.Pool.Query(ctx, `WITH due AS (
 SELECT business_line,end_user,root_exec_id,effect_id,dimension FROM budget_reservations
 WHERE state IN ('reserved','unknown_held') AND next_check_at <= $1
  AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_user_slot(end_user) AND f.state = 'fenced')
 ORDER BY next_check_at,business_line,end_user,root_exec_id,effect_id,dimension
 LIMIT $2 FOR UPDATE SKIP LOCKED
)
UPDATE budget_reservations r SET next_check_at=$3 FROM due d
WHERE (r.business_line,r.end_user,r.root_exec_id,r.effect_id,r.dimension)=
(d.business_line,d.end_user,d.root_exec_id,d.effect_id,d.dimension)
RETURNING `+openColumns, now, limit, now.Add(usage.BudgetCheckInterval)))
}
