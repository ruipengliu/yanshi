package pg

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SessionLockNamespace 统一会话事务顾问锁命名空间，避免不同模块各自加锁导致多倍 RTT。
const SessionLockNamespace int64 = 443447

// LockSessionSQL 在当前 schema 命名空间下按会话 ID 获取事务级顾问锁。
// 必须作为独立语句在其他读写之前执行，使 READ COMMITTED 后续语句看到持锁等待期间提交的状态。
const LockSessionSQL = `SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':session:' || $1, 443447))`

// SessionTxState 记录单个 PostgreSQL 事务内已验证的隔离级别、已持锁会话、
// 已通过墓碑/围栏校验的会话，以及事务提交后的回调（如本地 Notifier 提示）。
type SessionTxState struct {
	ReadCommittedVerified   bool
	LockedSessions          map[string]bool
	LiveSessions            map[string]bool
	TombstoneCleanAtMarkGen uint64
	onCommit                []func()
}

// SessionState 返回绑定到 pool 的当前事务状态；未加入或连接池不匹配时返回 nil。
func SessionState(ctx context.Context, pool *pgxpool.Pool) *SessionTxState {
	if scope, ok := ctx.Value(transactionKey{}).(transactionScope); ok && scope.pool == pool {
		return scope.state
	}
	return nil
}

// OnSessionTxCommit 注册事务提交成功后的回调；当前不在 BeginSessionTx 作用域内时返回 false。
func OnSessionTxCommit(ctx context.Context, pool *pgxpool.Pool, fn func()) bool {
	if fn == nil {
		return false
	}
	st := SessionState(ctx, pool)
	if st == nil {
		return false
	}
	st.onCommit = append(st.onCommit, fn)
	return true
}

// LockSession 在当前事务中对 sid 获取统一会话顾问锁；若同一事务已持有则直接跳过。
func LockSession(ctx context.Context, pool *pgxpool.Pool, tx pgx.Tx, sid string) error {
	st := SessionState(ctx, pool)
	if st != nil && st.LockedSessions[sid] {
		return nil
	}
	if _, err := tx.Exec(ctx, LockSessionSQL, sid); err != nil {
		return err
	}
	if st != nil {
		if st.LockedSessions == nil {
			st.LockedSessions = make(map[string]bool)
		}
		st.LockedSessions[sid] = true
	}
	return nil
}

// BeginSessionTx 开启 READ COMMITTED 事务，先获取统一会话顾问锁，
// 并在事务成功提交后按注册顺序执行 onCommit 回调。
func BeginSessionTx(ctx context.Context, pool *pgxpool.Pool, sid string, fn func(context.Context, pgx.Tx) error) error {
	if err := CheckPool(ctx, nil); err != nil {
		return err
	}
	state := &SessionTxState{
		ReadCommittedVerified: true,
		LockedSessions:        make(map[string]bool),
	}
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		txCtx := context.WithValue(ctx, transactionKey{}, transactionScope{pool: pool, tx: tx, state: state})
		if err := LockSession(txCtx, pool, tx, sid); err != nil {
			return err
		}
		return fn(txCtx, tx)
	})
	if err == nil {
		for _, cb := range state.onCommit {
			cb()
		}
	}
	return err
}

type standaloneTombstoneKey struct{}

// WithStandaloneTombstoneTracker 为独立（非 SessionTx）日志追加挂载墓碑校验代数槽位。
func WithStandaloneTombstoneTracker(ctx context.Context) (context.Context, *uint64) {
	var gen uint64
	return context.WithValue(ctx, standaloneTombstoneKey{}, &gen), &gen
}

// HasStandaloneTombstoneTracker 报告 ctx 是否挂载了独立追加墓碑追踪槽位。
func HasStandaloneTombstoneTracker(ctx context.Context) bool {
	slot, ok := ctx.Value(standaloneTombstoneKey{}).(*uint64)
	return ok && slot != nil
}

// MarkStandaloneTombstoneClean 记录独立日志追加同时观察到无墓碑时的代数。
func MarkStandaloneTombstoneClean(ctx context.Context, gen uint64) {
	if gen == 0 {
		return
	}
	if slot, ok := ctx.Value(standaloneTombstoneKey{}).(*uint64); ok && slot != nil {
		*slot = gen
	}
}

type projectionSummaryTracker struct {
	summaryGen   uint64
	tombstoneGen uint64
}

type projectionSummaryKey struct{}

// WithProjectionSummaryTracker 为 LoadProjection 挂载零摘要与墓碑干净代数槽位。
func WithProjectionSummaryTracker(ctx context.Context) (context.Context, *uint64, *uint64) {
	t := &projectionSummaryTracker{}
	return context.WithValue(ctx, projectionSummaryKey{}, t), &t.summaryGen, &t.tombstoneGen
}

// MarkProjectionSummaryClean 由 LoadProjection 在单次往返确认无摘要且无墓碑时写入代数。
func MarkProjectionSummaryClean(ctx context.Context, summaryGen, tombstoneGen uint64) {
	if summaryGen == 0 || tombstoneGen == 0 {
		return
	}
	if t, ok := ctx.Value(projectionSummaryKey{}).(*projectionSummaryTracker); ok && t != nil {
		t.summaryGen = summaryGen
		t.tombstoneGen = tombstoneGen
	}
}
