// Package pgsandbox 是沙箱控制器共享状态（去重账本、活跃记录）的 PostgreSQL 实现。
package pgsandbox

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// Ledger 由控制器按 Session 绑定给 SDK；优先沿用调用方上下文，无截止时间时附加默认超时。
type Ledger struct{ Pool *pgxpool.Pool }

var _ sandbox.ContextLedger = Ledger{}

const ledgerTimeout = 10 * time.Second

func withLedgerTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		return context.WithTimeout(context.Background(), ledgerTimeout)
	}
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, ledgerTimeout)
}

func (l Ledger) Get(sessionID, callID string) (*nodesdk.Record, error) {
	return l.GetContext(context.Background(), sessionID, callID)
}

func (l Ledger) GetContext(ctx context.Context, sessionID, callID string) (*nodesdk.Record, error) {
	if sessionID == "" {
		return nil, fmt.Errorf("sandbox ledger: Session is required")
	}
	ctx, cancel := withLedgerTimeout(ctx)
	defer cancel()
	return scanRecord(l.Pool.QueryRow(ctx, selectRecord, sessionID, callID), sessionID)
}

const selectRecord = `SELECT state, result, updated_at, effect_id, dispatch_epoch, delivery_no,
 execution_jti, approval_jti, command_binding_sha256, first_started_at
 FROM sandbox_ledger WHERE session_id = $1 AND call_id = $2`

func scanRecord(row pgx.Row, sessionID string) (*nodesdk.Record, error) {
	var state int16
	var result []byte
	var first *time.Time
	r := &nodesdk.Record{SessionID: sessionID}
	err := row.Scan(&state, &result, &r.UpdatedAt, &r.EffectID, &r.DispatchEpoch, &r.DeliveryNo,
		&r.ExecutionJTI, &r.ApprovalJTI, &r.CommandBindingSHA256, &first)
	if errors.Is(err, pgx.ErrNoRows) {
		return &nodesdk.Record{}, nil
	}
	if err != nil {
		return nil, err
	}
	r.State = nodesdk.State(state)
	r.UpdatedAt = r.UpdatedAt.UTC()
	if first != nil {
		r.FirstStartedAt = first.UTC()
	}
	if result != nil {
		r.Result = &v2.InvokeResult{}
		if err := proto.Unmarshal(result, r.Result); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (l Ledger) Put(sessionID, callID string, r *nodesdk.Record) error {
	return l.PutContext(context.Background(), sessionID, callID, r)
}

func (l Ledger) PutContext(ctx context.Context, sessionID, callID string, r *nodesdk.Record) error {
	if sessionID == "" || r.SessionID != sessionID {
		return fmt.Errorf("sandbox ledger: session mismatch")
	}
	ctx, cancel := withLedgerTimeout(ctx)
	defer cancel()
	var result []byte
	if r.Result != nil {
		b, err := proto.Marshal(r.Result)
		if err != nil {
			return err
		}
		result = b
	}
	args, err := recordArgs(callID, r, result)
	if err != nil {
		return err
	}
	_, err = l.Pool.Exec(ctx, insertRecord+`
		ON CONFLICT (session_id, call_id) DO UPDATE SET
			state = $3, result = $4, updated_at = $5, effect_id = $6, dispatch_epoch = $7,
			delivery_no = $8, execution_jti = $9, approval_jti = $10, command_binding_sha256 = $11,
			first_started_at = $12`, args...)
	return err
}

const insertRecord = `INSERT INTO sandbox_ledger
 (session_id, call_id, state, result, updated_at, effect_id, dispatch_epoch, delivery_no,
 execution_jti, approval_jti, command_binding_sha256, first_started_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`

func updatedAt(r *nodesdk.Record) time.Time {
	if r.UpdatedAt.IsZero() {
		return time.Now()
	}
	return r.UpdatedAt
}

func recordArgs(callID string, r *nodesdk.Record, result []byte) ([]any, error) {
	if r.State < 0 || r.State > math.MaxInt16 {
		return nil, fmt.Errorf("sandbox ledger: invalid state %d", r.State)
	}
	var first *time.Time
	if !r.FirstStartedAt.IsZero() {
		first = &r.FirstStartedAt
	}
	return []any{r.SessionID, callID, int16(r.State), result, updatedAt(r), r.EffectID, r.DispatchEpoch, r.DeliveryNo,
		r.ExecutionJTI, r.ApprovalJTI, r.CommandBindingSHA256, first}, nil
}

// ClaimStarted 只允许同一受控命令推进投递，接管不能重置幂等窗口。
func (l Ledger) ClaimStarted(sessionID, callID string, r *nodesdk.Record) (bool, *nodesdk.Record, error) {
	return l.ClaimStartedContext(context.Background(), sessionID, callID, r)
}

func (l Ledger) ClaimStartedContext(ctx context.Context, sessionID, callID string, r *nodesdk.Record) (bool, *nodesdk.Record, error) {
	if sessionID == "" || r == nil || r.SessionID != sessionID || r.State != nodesdk.StateStarted || r.EffectID == "" || r.CommandBindingSHA256 == "" || r.FirstStartedAt.IsZero() {
		return false, nil, nodesdk.ErrControlledRejected
	}
	args, err := recordArgs(callID, r, nil)
	if err != nil {
		return false, nil, err
	}
	ctx, cancel := withLedgerTimeout(ctx)
	defer cancel()
	var existing *nodesdk.Record
	var claimed bool
	err = pgx.BeginFunc(ctx, l.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, insertRecord+" ON CONFLICT (session_id, call_id) DO NOTHING", args...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			claimed = true
			return nil
		}
		tag, err = tx.Exec(ctx, `
			UPDATE sandbox_ledger SET dispatch_epoch = $5, delivery_no = $6,
				execution_jti = $7, approval_jti = $8, updated_at = $9, result = NULL
			WHERE session_id = $1 AND call_id = $2 AND state = 1
				AND effect_id = $3 AND command_binding_sha256 = $4 AND first_started_at IS NOT NULL
				AND (dispatch_epoch < $5 OR (dispatch_epoch = $5 AND delivery_no < $6))`,
			sessionID, callID, r.EffectID, r.CommandBindingSHA256, r.DispatchEpoch, r.DeliveryNo,
			r.ExecutionJTI, r.ApprovalJTI, updatedAt(r))
		if err != nil {
			return err
		}
		claimed = tag.RowsAffected() == 1
		existing, err = scanRecord(tx.QueryRow(ctx, selectRecord, sessionID, callID), sessionID)
		return err
	})
	if err != nil {
		return false, nil, err
	}
	return claimed, existing, nil
}

// CompleteStarted 仅允许当前投递完成记录。删除或接管之后迟到的结果不能重新写入。
func (l Ledger) CompleteStarted(sessionID, callID string, r *nodesdk.Record) error {
	return l.CompleteStartedContext(context.Background(), sessionID, callID, r)
}

func (l Ledger) CompleteStartedContext(ctx context.Context, sessionID, callID string, r *nodesdk.Record) error {
	if sessionID == "" || r == nil || r.SessionID != sessionID || r.State != nodesdk.StateDone || r.Result == nil || r.Result.CallId != callID || r.FirstStartedAt.IsZero() {
		return nodesdk.ErrClaimLost
	}
	data, err := proto.Marshal(r.Result)
	if err != nil {
		return err
	}
	args, err := recordArgs(callID, r, data)
	if err != nil {
		return err
	}
	ctx, cancel := withLedgerTimeout(ctx)
	defer cancel()
	tag, err := l.Pool.Exec(ctx, `UPDATE sandbox_ledger SET state=$3,result=$4,updated_at=$5
        WHERE session_id=$1 AND call_id=$2 AND state=1 AND effect_id=$6 AND dispatch_epoch=$7
          AND delivery_no=$8 AND execution_jti=$9 AND approval_jti=$10
          AND command_binding_sha256=$11 AND first_started_at=$12`, args...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return nodesdk.ErrClaimLost
	}
	return nil
}

func (l Ledger) Forget(sessionID string) error {
	return l.ForgetContext(context.Background(), sessionID)
}

func (l Ledger) ForgetContext(ctx context.Context, sessionID string) error {
	ctx, cancel := withLedgerTimeout(ctx)
	defer cancel()
	_, err := l.Pool.Exec(ctx, `DELETE FROM sandbox_ledger WHERE session_id = $1`, sessionID)
	return err
}

func (l Ledger) HasSession(sessionID string) (bool, error) {
	return l.HasSessionContext(context.Background(), sessionID)
}

func (l Ledger) HasSessionContext(ctx context.Context, sessionID string) (bool, error) {
	ctx, cancel := withLedgerTimeout(ctx)
	defer cancel()
	var exists bool
	err := l.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM sandbox_ledger WHERE session_id = $1)`, sessionID).Scan(&exists)
	return exists, err
}

func (l Ledger) Prune(before time.Time) error {
	ctx, cancel := context.WithTimeout(context.Background(), ledgerTimeout)
	defer cancel()
	return l.prune(ctx, before, false)
}

// PruneContext 让分片维护沿用外层预算；删除成功本身就是下一批的持久续扫位置。
func (l Ledger) PruneContext(ctx context.Context, before time.Time) error {
	return l.prune(ctx, before, true)
}

func (l Ledger) prune(ctx context.Context, before time.Time, bounded bool) error {
	query := `SELECT DISTINCT session_id FROM sandbox_ledger WHERE updated_at < $1 ORDER BY session_id`
	if bounded {
		query += " LIMIT 1000"
	}
	rows, err := l.Pool.Query(ctx, query, before)
	if err != nil {
		return err
	}
	sessions, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, sid := range sessions {
		if _, err := l.Pool.Exec(ctx, `DELETE FROM sandbox_ledger WHERE session_id = $1 AND updated_at < $2`, sid, before); err != nil {
			return err
		}
	}
	return nil
}

type Activity struct{ Pool *pgxpool.Pool }

var _ sandbox.Activity = Activity{}

func (a Activity) Touch(ctx context.Context, id string, at time.Time) error {
	_, err := a.Pool.Exec(ctx, `
		INSERT INTO sandbox_activity (sandbox_id, last_active) VALUES ($1, $2)
		ON CONFLICT (sandbox_id) DO UPDATE SET last_active = greatest(sandbox_activity.last_active, $2)`, id, at)
	return err
}

func (a Activity) ClaimIdle(ctx context.Context, before time.Time, limit int) ([]string, error) {
	rows, err := a.Pool.Query(ctx, `
		DELETE FROM sandbox_activity WHERE sandbox_id IN (
			SELECT sandbox_id FROM sandbox_activity WHERE last_active < $1
            AND NOT EXISTS (SELECT FROM slot_fences f WHERE f.slot=yanshi_session_slot(sandbox_id) AND f.state='fenced')
            AND NOT EXISTS (SELECT 1 FROM sandbox_items q WHERE q.session_id = sandbox_activity.sandbox_id)
            AND NOT EXISTS (SELECT 1 FROM inbox i WHERE i.node_id = sandbox_activity.sandbox_id)
			ORDER BY sandbox_id LIMIT $2 FOR UPDATE SKIP LOCKED)
		RETURNING sandbox_id`, before, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (a Activity) Delete(ctx context.Context, id string) error {
	_, err := a.Pool.Exec(ctx, `DELETE FROM sandbox_activity WHERE sandbox_id = $1`, id)
	return err
}

func (a Activity) DeleteIfIdle(ctx context.Context, id string, notAfter time.Time) (bool, error) {
	tag, err := a.Pool.Exec(ctx, `DELETE FROM sandbox_activity WHERE sandbox_id = $1 AND last_active <= $2`, id, notAfter)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (a Activity) Contains(ctx context.Context, id string) (bool, error) {
	var has bool
	err := a.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM sandbox_activity WHERE sandbox_id = $1)`, id).Scan(&has)
	return has, err
}
