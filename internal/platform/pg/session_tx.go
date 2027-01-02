package pg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// 会话锁单独成句，保证 READ COMMITTED 的下一个语句能看到等待期间提交的写入。
// 同时发送 BEGIN 与加锁语句时，pgx 的 BeginQuery 不接受绑定参数。只拼接固定长度
// 的十六进制摘要，避免把会话标识放进 SQL 文本。所有入口使用同一锁键和 schema。
func sessionLockKey(sid string) string {
	sum := sha256.Sum256([]byte(sid))
	return hex.EncodeToString(sum[:])
}

// SessionTxState 记录单个 PostgreSQL 事务内已验证的隔离级别、已持锁会话、
// 已通过墓碑/围栏校验的会话，以及事务提交后的回调（如本地 Notifier 提示）。
type SessionTxState struct {
	ReadCommittedVerified bool
	LockedSessions        map[string]bool
	LiveSessions          map[string]bool
	onCommit              []func()
	closed                atomic.Bool
}

// SessionState 返回绑定到 pool 的活跃事务状态；未加入、连接池不匹配或事务已关闭时返回 nil。
func SessionState(ctx context.Context, pool *pgxpool.Pool) *SessionTxState {
	if scope, ok := ctx.Value(transactionKey{}).(transactionScope); ok && scope.pool == pool {
		if scope.state != nil && scope.state.closed.Load() {
			return nil
		}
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

const lockSessionSQL = "SELECT yanshi_lock_session($1)"

// QueueSessionLock 把会话锁排在读写语句之前，后续语句才能看见等待期间的提交。
func QueueSessionLock(batch *pgx.Batch, sid string) {
	batch.Queue(lockSessionSQL, sessionLockKey(sid))
}

// LockSession 在当前事务中对 sid 获取统一会话顾问锁；若同一事务已持有则直接跳过。
func LockSession(ctx context.Context, pool *pgxpool.Pool, tx pgx.Tx, sid string) error {
	st := SessionState(ctx, pool)
	if st != nil && st.LockedSessions[sid] {
		return nil
	}
	if _, err := tx.Exec(ctx, lockSessionSQL, sessionLockKey(sid)); err != nil {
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

type lockedSessionTx struct {
	pgx.Tx
	state *SessionTxState
}

func (t lockedSessionTx) Commit(ctx context.Context) error {
	defer t.state.closed.Store(true)
	err := t.Tx.Commit(ctx)
	if err == nil {
		for _, cb := range t.state.onCommit {
			cb()
		}
	}
	return err
}

func (t lockedSessionTx) Rollback(ctx context.Context) error {
	defer t.state.closed.Store(true)
	return t.Tx.Rollback(ctx)
}

// BeginLockedSessionTx 以单次往返开启 READ COMMITTED 事务并获取 sid 的统一会话锁，
// 返回带有已验证 SessionTxState 的事务上下文与事务句柄，由调用方负责提交或回滚。
// 返回的事务在 Commit/Rollback 时自动关闭状态并在成功提交后执行 onCommit 回调。
func BeginLockedSessionTx(ctx context.Context, pool *pgxpool.Pool, sid string) (context.Context, pgx.Tx, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return nil, nil, err
	}
	enteredCtx, err := storage.EnterSessionTxContext(txscope.Bind(ctx, sid), sid)
	if err != nil {
		return nil, nil, err
	}
	begin := "BEGIN ISOLATION LEVEL READ COMMITTED; SELECT yanshi_lock_session('" + sessionLockKey(sid) + "')"
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{BeginQuery: begin})
	if err != nil {
		return nil, nil, err
	}
	state := &SessionTxState{
		ReadCommittedVerified: true,
		LockedSessions:        map[string]bool{sid: true},
	}
	wrapped := lockedSessionTx{Tx: tx, state: state}
	txCtx := context.WithValue(enteredCtx, transactionKey{}, transactionScope{pool: pool, tx: wrapped, state: state})
	return txCtx, wrapped, nil
}

// BeginSessionTx 开启 READ COMMITTED 事务，先获取统一会话顾问锁，
// 并在事务成功提交后按注册顺序执行 onCommit 回调。
func BeginSessionTx(ctx context.Context, pool *pgxpool.Pool, sid string, fn func(context.Context, pgx.Tx) error) error {
	if err := txscope.RequireOutside(ctx); err != nil {
		return err
	}
	enteredCtx, err := storage.EnterSessionTxContext(txscope.Bind(ctx, sid), sid)
	if err != nil {
		return err
	}
	state := &SessionTxState{
		ReadCommittedVerified: true,
		LockedSessions:        map[string]bool{sid: true},
	}
	begin := "BEGIN ISOLATION LEVEL READ COMMITTED; SELECT yanshi_lock_session('" + sessionLockKey(sid) + "')"
	err = pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{BeginQuery: begin}, func(tx pgx.Tx) error {
		defer state.closed.Store(true)
		txCtx := context.WithValue(enteredCtx, transactionKey{}, transactionScope{pool: pool, tx: tx, state: state})
		return fn(txCtx, tx)
	})
	if err == nil {
		for _, cb := range state.onCommit {
			cb()
		}
	}
	return err
}

// SessionDeleted 检查 session_tombstones 与 end_user_tombstones（纯存在性，无墙钟放行）。
// 当 sessions 索引行缺失时，在单次 SQL 往返中按需取回热快照与 seq=1 首事件解析所有者并复核用户墓碑；
// 若存在底层数据但无法解析有效所有者则安全失败（Fail-Closed）。
func SessionDeleted(
	ctx context.Context,
	q interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	},
	sessionID string,
	decodeSnapshot func(data []byte, sessionID string, seq uint64) (bl, eu string),
) (bool, error) {
	var deleted, hasSession, hasData bool
	var snapSeq pgtype.Int8
	var snapData []byte
	var evData []byte
	var evSchema pgtype.Int2
	err := q.QueryRow(ctx, `
		WITH status AS (
			SELECT
				EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)
				OR EXISTS (
					SELECT 1 FROM sessions s
					JOIN end_user_tombstones t
					  ON t.business_line = s.business_line AND t.end_user = s.end_user
					WHERE s.session_id = $1
				) AS deleted,
				EXISTS (SELECT 1 FROM sessions WHERE session_id = $1) AS has_session
		)
		SELECT
			st.deleted,
			st.has_session,
			CASE WHEN NOT st.deleted AND NOT st.has_session THEN
				EXISTS (SELECT 1 FROM events WHERE session_id = $1)
				OR EXISTS (SELECT 1 FROM session_snapshots WHERE session_id = $1)
				OR EXISTS (SELECT 1 FROM session_archives WHERE session_id = $1)
			ELSE false END,
			CASE WHEN NOT st.deleted AND NOT st.has_session THEN (SELECT seq FROM session_snapshots WHERE session_id = $1) END,
			CASE WHEN NOT st.deleted AND NOT st.has_session THEN (SELECT data FROM session_snapshots WHERE session_id = $1) END,
			CASE WHEN NOT st.deleted AND NOT st.has_session THEN (SELECT data FROM events WHERE session_id = $1 AND seq = 1) END,
			CASE WHEN NOT st.deleted AND NOT st.has_session THEN (SELECT schema_version FROM events WHERE session_id = $1 AND seq = 1) END
		FROM status st`, sessionID).Scan(&deleted, &hasSession, &hasData, &snapSeq, &snapData, &evData, &evSchema)
	if err != nil {
		return false, err
	}
	if deleted {
		return true, nil
	}
	if hasSession || !hasData {
		return false, nil
	}
	var bl, eu string
	if decodeSnapshot != nil && snapSeq.Valid && snapSeq.Int64 > 0 && len(snapData) > 0 {
		bl, eu = decodeSnapshot(snapData, sessionID, uint64(snapSeq.Int64))
	}
	if (bl == "" || eu == "") && len(evData) > 0 && evSchema.Valid && evSchema.Int16 == 1 {
		ev := &v1.Event{}
		if err := (proto.UnmarshalOptions{NoLazyDecoding: true}).Unmarshal(evData, ev); err == nil &&
			ev.GetSessionId() == sessionID && ev.GetSeq() == 1 {
			if c := ev.GetSessionCreated(); c != nil {
				bl, eu = c.GetBusinessLine(), c.GetEndUser()
			}
		}
	}
	if bl == "" || eu == "" {
		return false, errors.New("pg: cannot resolve session owner for tombstone verification")
	}
	err = q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM end_user_tombstones WHERE business_line = $1 AND end_user = $2)`, bl, eu).Scan(&deleted)
	return deleted, err
}
