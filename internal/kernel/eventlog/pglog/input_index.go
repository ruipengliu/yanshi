package pglog

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// InputIndex 是输入接受索引的 PostgreSQL 实现。
type InputIndex struct{ Pool *pgxpool.Pool }

// NewInputIndex 返回基于指定连接池的输入接受索引。
func NewInputIndex(pool *pgxpool.Pool) InputIndex { return InputIndex{Pool: pool} }

// UsesPool 报告索引是否与给定连接池共库，供 pglog 单条 CTE 原子写入判断。
func (s InputIndex) UsesPool(pool *pgxpool.Pool) bool { return s.Pool == pool }

var _ storage.InputIndexStore = InputIndex{}

const inputStateSQL = `SELECT indexed_through_seq, current_exec_id, current_exec_seq, updated_at
	FROM input_acceptance_state WHERE session_id = $1`

func scanInputState(r pgx.Row) (storage.InputIndexState, error) {
	var st storage.InputIndexState
	err := r.Scan(&st.IndexedThroughSeq, &st.CurrentExecID, &st.CurrentExecSeq, &st.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	return st, err
}

func (s InputIndex) Watermark(ctx context.Context, sid string) (uint64, error) {
	tx, joined, err := pg.Tx(ctx, s.Pool)
	if err != nil {
		return 0, err
	}
	var st storage.InputIndexState
	if joined {
		st, err = scanInputState(tx.QueryRow(ctx, inputStateSQL, sid))
	} else {
		st, err = scanInputState(s.Pool.QueryRow(ctx, inputStateSQL, sid))
	}
	return st.IndexedThroughSeq, err
}

func (s InputIndex) Lookup(ctx context.Context, sid, id string, through uint64) ([]storage.InputAcceptance, error) {
	tx, joined, err := pg.Tx(ctx, s.Pool)
	if err != nil {
		return nil, err
	}
	query := s.Pool.Query
	if joined {
		query = tx.Query
	}
	if through == 0 {
		return nil, nil
	}
	if through > math.MaxInt64 {
		return nil, eventlog.ErrInputIndexNotReady
	}
	// 一个查询快照须同时看到水位和接受行，避免并发清理把历史命中变成首次提交。
	rows, err := query(ctx, `SELECT coalesce(a.accepted_seq, 0), coalesce(a.event_id, ''), coalesce(a.exec_id, ''),
		coalesce(a.kind, ''), coalesce(a.causal_root_seq, 0), a.created_at
		FROM input_acceptance_state w
		LEFT JOIN LATERAL (
			SELECT accepted_seq, event_id, exec_id, kind, causal_root_seq, created_at
			FROM input_acceptances
			WHERE session_id = w.session_id AND input_id = $2 AND accepted_seq <= $3
			ORDER BY accepted_seq LIMIT 2
		) a ON true
		WHERE w.session_id = $1 AND w.indexed_through_seq >= $3
		ORDER BY a.accepted_seq`, sid, id, through)
	if err != nil {
		return nil, err
	}
	hits, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (storage.InputAcceptance, error) {
		a := storage.InputAcceptance{SessionID: sid, InputID: id}
		var at *time.Time
		err := r.Scan(&a.AcceptedSeq, &a.EventID, &a.ExecID, &a.Kind, &a.CausalRootSeq, &at)
		if at != nil {
			a.CreatedAt = *at
		}
		return a, err
	})
	if err != nil {
		return nil, err
	}
	if len(hits) == 0 {
		return nil, eventlog.ErrInputIndexNotReady
	}
	if hits[0].AcceptedSeq == 0 {
		return nil, nil
	}
	return hits, nil
}

func (s InputIndex) IndexAppend(ctx context.Context, sid string, expected uint64, events []*v1.Event) error {
	return s.write(ctx, sid, expected, events, true)
}

func (s InputIndex) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if _, _, err := storage.ApplyInputPage(storage.InputIndexState{IndexedThroughSeq: after}, sid, after, events); err != nil {
		if errors.Is(err, storage.ErrGap) {
			return eventlog.ErrInputIndexGap
		}
		return err
	}
	return s.write(ctx, sid, after, events, false)
}

func (s InputIndex) write(ctx context.Context, sid string, after uint64, events []*v1.Event, appendOnly bool) error {
	if len(events) == 0 {
		return nil
	}
	return s.inTx(ctx, func(tx pgx.Tx) error {
		if appendOnly {
			if handled, err := appendInputIndependent(ctx, tx, sid, after, events); handled || err != nil {
				return err
			}
		}
		if after == 0 {
			if _, err := tx.Exec(ctx, `INSERT INTO input_acceptance_state (session_id, indexed_through_seq, updated_at)
				VALUES ($1, 0, $2) ON CONFLICT DO NOTHING`, sid, events[0].GetTime().AsTime()); err != nil {
				return err
			}
		}
		st, err := scanInputState(tx.QueryRow(ctx, inputStateSQL+` FOR UPDATE`, sid))
		if err != nil || (appendOnly && st.IndexedThroughSeq != after) {
			return err
		}
		next, rows, err := storage.ApplyInputPage(st, sid, after, events)
		if errors.Is(err, storage.ErrGap) {
			return eventlog.ErrInputIndexGap
		}
		if err != nil || next.IndexedThroughSeq == st.IndexedThroughSeq {
			return err
		}
		if len(rows) > 0 {
			batch := &pgx.Batch{}
			for _, a := range rows {
				batch.Queue(`INSERT INTO input_acceptances
					(session_id, input_id, accepted_seq, event_id, exec_id, kind, causal_root_seq, created_at)
					VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, sid, a.InputID, a.AcceptedSeq, a.EventID,
					a.ExecID, a.Kind, a.CausalRootSeq, a.CreatedAt)
			}
			if err := tx.SendBatch(ctx, batch).Close(); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `UPDATE input_acceptance_state SET indexed_through_seq = $2, current_exec_id = $3,
			current_exec_seq = $4, updated_at = $5 WHERE session_id = $1`,
			sid, next.IndexedThroughSeq, next.CurrentExecID, next.CurrentExecSeq, next.UpdatedAt)
		return err
	})
}

func appendInputIndependent(ctx context.Context, tx pgx.Tx, sid string, after uint64, events []*v1.Event) (bool, error) {
	next, rows, err := storage.ApplyInputPage(storage.InputIndexState{IndexedThroughSeq: after}, sid, after, events)
	if errors.Is(err, storage.ErrGap) {
		return false, eventlog.ErrInputIndexGap
	}
	if err != nil {
		return false, err
	}
	if len(rows) == 0 && next.CurrentExecSeq == 0 {
		if after == 0 {
			_, err = tx.Exec(ctx, `INSERT INTO input_acceptance_state (session_id,indexed_through_seq,updated_at)
				VALUES ($1,$2,$3) ON CONFLICT (session_id) DO UPDATE
				SET indexed_through_seq=EXCLUDED.indexed_through_seq, updated_at=EXCLUDED.updated_at
				WHERE input_acceptance_state.indexed_through_seq=0`, sid, next.IndexedThroughSeq, next.UpdatedAt)
		} else {
			_, err = tx.Exec(ctx, `UPDATE input_acceptance_state SET indexed_through_seq = $3, updated_at = $4
				WHERE session_id = $1 AND indexed_through_seq = $2`, sid, after, next.IndexedThroughSeq, next.UpdatedAt)
		}
		return true, err
	}
	if after == 0 || len(rows) != 1 || rows[0].CausalRootSeq <= after {
		return false, nil
	}
	a := rows[0]
	_, err = tx.Exec(ctx, `WITH advanced AS (
			UPDATE input_acceptance_state SET indexed_through_seq=$3,current_exec_id=$4,current_exec_seq=$5,updated_at=$6
			WHERE session_id=$1 AND indexed_through_seq=$2 RETURNING session_id
		)
		INSERT INTO input_acceptances
			(session_id, input_id, accepted_seq, event_id, exec_id, kind, causal_root_seq, created_at)
		SELECT session_id,$7,$8,$9,$10,$11,$12,$13 FROM advanced`,
		sid, after, next.IndexedThroughSeq, next.CurrentExecID, next.CurrentExecSeq, next.UpdatedAt,
		a.InputID, a.AcceptedSeq, a.EventID, a.ExecID, a.Kind, a.CausalRootSeq, a.CreatedAt)
	return true, err
}

func (s InputIndex) DeleteSession(ctx context.Context, sid string) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM input_acceptance_state WHERE session_id = $1`, sid); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM input_acceptances WHERE session_id = $1`, sid)
		return err
	})
}

func (s InputIndex) HasSession(ctx context.Context, sid string) (bool, error) {
	tx, joined, err := pg.Tx(ctx, s.Pool)
	if err != nil {
		return false, err
	}
	query := s.Pool.QueryRow
	if joined {
		query = tx.QueryRow
	}
	var has bool
	err = query(ctx, `SELECT EXISTS (SELECT 1 FROM input_acceptance_state WHERE session_id = $1)
		OR EXISTS (SELECT 1 FROM input_acceptances WHERE session_id = $1)`, sid).Scan(&has)
	return has, err
}

func (s InputIndex) inTx(ctx context.Context, f func(pgx.Tx) error) error {
	tx, joined, err := pg.Tx(ctx, s.Pool)
	if err != nil {
		return err
	}
	if joined {
		return f(tx)
	}
	return pgx.BeginTxFunc(ctx, s.Pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, f)
}
