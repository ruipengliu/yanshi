// Package pgqueue 是 workqueue.Queue 的 PostgreSQL 实现。认领使用 FOR UPDATE SKIP LOCKED，
// 多个实例可并发认领而互不阻塞。时间由 clock.Clock 提供，便于测试与模拟。
package pgqueue

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
)

// 队列表：Sessions 是 Worker 的工作队列，Sandboxes 是沙箱控制器的队列。
const (
	Sessions  = "work_items"
	Sandboxes = "sandbox_items"
	// Janitor 是 Session 清理（关闭与删除）的队列，键为 Session ID。
	Janitor = "janitor_items"
)

type Queue struct {
	pool    *pgxpool.Pool
	clock   clock.Clock
	table   string
	horizon time.Duration
	plans   [workqueue.Interactive + 1]queuePlan

	notifier  *pg.Notifier
	readyOnce sync.Once
	ready     <-chan struct{}
}

// WithNotifier 启用入队信号（workqueue.Signaler）：入队时 NOTIFY，各进程的空闲 Worker 立即认领。
func (q *Queue) WithNotifier(n *pg.Notifier) *Queue {
	q.notifier = n
	return q
}

// Ready 返回入队信号；未启用时返回 nil（永不就绪，等待者只靠轮询）。
func (q *Queue) Ready() <-chan struct{} {
	if q.notifier == nil {
		return nil
	}
	q.readyOnce.Do(func() { q.ready, _ = q.notifier.Subscribe(pg.TopicWork, q.table) })
	return q.ready
}

// New 返回基于 table 的队列；只有 Sessions 将远期停放移到到期表。
func New(pool *pgxpool.Pool, c clock.Clock, table string) *Queue {
	if table != Sessions && table != Sandboxes && table != Janitor {
		panic("pgqueue: unknown table " + table)
	}
	q := &Queue{pool: pool, clock: c, table: table, horizon: workqueue.DefaultHorizon}
	for i := range q.plans {
		q.plans[i] = q.buildPlan(workqueue.Priority(i))
	}
	return q
}

// q 把 SQL 中的 work_items 替换为本队列的表名。
func (q *Queue) q(sql string) string { return strings.ReplaceAll(sql, "work_items", q.table) }

var (
	_ workqueue.Queue    = (*Queue)(nil)
	_ workqueue.Signaler = (*Queue)(nil)
	_ workqueue.Stats    = (*Queue)(nil)
)

func (q *Queue) Enqueue(ctx context.Context, sessionID string, class workqueue.Class) error {
	txCtx, tx, joined, err := q.JoinOrBeginEnqueue(ctx, sessionID)
	if err != nil {
		return err
	}
	if !joined {
		defer func() { _ = tx.Rollback(txCtx) }()
	}
	// 通知、到期表撤回与入队在单条 CTE 内原子完成；槽位被围栏冻结时拒绝写入并返回 ErrSlotFenced。
	var dueCTE, upsert string
	if q.table == Sessions {
		dueCTE = `cleared_due AS (
			DELETE FROM work_dues WHERE session_id = $1 AND NOT (SELECT fenced FROM fence) RETURNING ord, due_at
		),`
		upsert = q.UpsertWithDuesSQL("SELECT $1, $4::text, $5::smallint, $6::timestamptz, NULL::bigint, NULL::bytea FROM fence WHERE NOT fence.fenced", "cleared_due")
	} else {
		upsert = q.UpsertSQL("SELECT $1, $4::text, $5::smallint, $6::timestamptz, NULL::bigint, NULL::bytea FROM fence WHERE NOT fence.fenced")
	}
	var fenced, claimable bool
	err = tx.QueryRow(txCtx, `
		WITH fence AS (
			SELECT ($7::int >= 0 AND EXISTS (SELECT 1 FROM slot_fences WHERE slot = $7 AND state = 'fenced')) AS fenced
		),
		`+dueCTE+`
		up AS (`+upsert+`)
		SELECT (SELECT fenced FROM fence),
		       coalesce((SELECT claimable FROM up), false),
		       (SELECT pg_notify($2, $3) FROM up WHERE up.claimable)`,
		sessionID, q.notifier.Channel(pg.TopicWork, q.table), q.table,
		class.BusinessLine, int16(class.Priority), q.clock.Now(), pg.SessionSlotArg(sessionID),
	).Scan(&fenced, &claimable, nil)
	if err == nil && fenced {
		return shard.ErrSlotFenced
	}
	if err != nil {
		return pg.SlotError(err)
	}
	if joined {
		if claimable {
			pg.OnSessionTxCommit(txCtx, q.pool, func() {
				q.notifier.SignalLocal(pg.TopicWork, q.table)
			})
		}
		return nil
	}
	if err := tx.Commit(txCtx); err != nil {
		return pg.SlotError(err)
	}
	if claimable {
		q.notifier.SignalLocal(pg.TopicWork, q.table)
	}
	return nil
}

// Table 返回队列对应的 PostgreSQL 表名（同时作为 TopicWork 通知键）。
func (q *Queue) Table() string { return q.table }

// UsesSessionsTable 报告当前队列是否使用含 work_dues 的 Sessions 主队列表。
func (q *Queue) UsesSessionsTable() bool { return q.table == Sessions }

// Now 是队列的当前时间（入队时刻，UpsertSQL 的 ready_at）。
func (q *Queue) Now() time.Time { return q.clock.Now() }

// UpsertSQL 是入队的数据修改语句（RETURNING claimable），供其他写入在同一语句中入队（pglog 的 eventlog.WakingLog）。
// 调用前须在同一事务中调用 JoinOrBeginEnqueue，串行化两张表之间的搬移。
// rows 返回会话、业务线、优先级、当前时间、事件末序号及用户标记。普通入队的后两项为 NULL。
// 已租出的项在归还时才可认领，挂起中的项从现在起算等待，已可认领的项保持原来的时刻。
func (q *Queue) UpsertSQL(rows string) string {
	return q.upsertSQL(rows, "")
}

// UpsertWithDuesSQL 与 UpsertSQL 相同，但直接消费同一语句中 dueCTE（RETURNING ord, due_at）删除的停放记录，
// 保留原 ord 并取较早的 ready_at，避免单独发送 DELETE FROM work_dues。
func (q *Queue) UpsertWithDuesSQL(rows, dueCTE string) string {
	return q.upsertSQL(rows, dueCTE)
}

func (q *Queue) upsertSQL(rows, dueCTE string) string {
	var col, value, merge string
	readyExpr := "r.ready_at"
	ordExpr := "nextval('work_seq')"
	if dueCTE != "" && q.table == Sessions {
		readyExpr = "LEAST(r.ready_at, COALESCE((SELECT due_at FROM " + dueCTE + "), r.ready_at))"
		ordExpr = "COALESCE((SELECT ord FROM " + dueCTE + "), nextval('work_seq'))"
	}
	if q.table == Sessions {
		col, value = ", wake_seq, admission_user", ", r.wake_seq, r.admission_user"
		// 只有 dirty 为真时旧序号才属于当前租期。普通唤醒不能被之后的事件覆盖。
		merge = `admission_user = coalesce(EXCLUDED.admission_user, work_items.admission_user),
			wake_seq = CASE
			WHEN NOT work_items.dirty THEN EXCLUDED.wake_seq
			WHEN work_items.wake_seq IS NULL OR EXCLUDED.wake_seq IS NULL THEN NULL
			ELSE greatest(work_items.wake_seq, EXCLUDED.wake_seq) END, `
	}
	return q.q(`
		INSERT INTO work_items (session_id, business_line, priority, ready_at, ord` + col + `)
		SELECT r.session_id, r.business_line, r.priority, ` + readyExpr + `, ` + ordExpr + value + `
		FROM (` + rows + `) AS r(session_id, business_line, priority, ready_at, wake_seq, admission_user)
		ON CONFLICT (session_id) DO UPDATE
		SET ` + merge + `dirty = work_items.dirty OR work_items.leased, parked_until = NULL,
			business_line = EXCLUDED.business_line, priority = EXCLUDED.priority,
			ready_at = CASE WHEN NOT work_items.leased AND work_items.parked_until > EXCLUDED.ready_at
				THEN EXCLUDED.ready_at ELSE work_items.ready_at END
		RETURNING (NOT work_items.leased) AS claimable`)
}

// NotifyArgs 是入队通知的频道与负载。
func (q *Queue) NotifyArgs(sessionID string) (channel, payload string) {
	return q.notifier.Channel(pg.TopicWork, q.table), q.table
}

type queuePlan struct{ claim, peek string }

func (q *Queue) plan(minimum workqueue.Priority) queuePlan {
	if minimum >= 0 && int(minimum) < len(q.plans) {
		return q.plans[minimum]
	}
	return q.buildPlan(minimum)
}

// 为每个优先级池编译固定查询。通用计划不能估计绑定参数的最低优先级，容易
// 退化成先读出全部就绪项再排序。只内联 int16 枚举，租户、会话等仍绑定参数。
// OFFSET 0 将按索引归并与池过滤分开，防止规划器把可选条件推进每个分支。
// 对候选行按 slot_fences 主键逐行反连接（O(1)），避免多分片下每次认领物化数百条非归属围栏行。
func (q *Queue) buildPlan(minimum workqueue.Priority) queuePlan {
	branch := func(condition string) string {
		return fmt.Sprintf(`(SELECT session_id, business_line, priority, ord FROM work_items
			WHERE %s AND priority >= %d
			ORDER BY priority DESC, ord)`, condition, int16(minimum))
	}
	candidates := q.q(`
		WITH available AS (
			` + branch("NOT leased AND parked_until IS NULL") + `
			UNION ALL
			` + branch("NOT leased AND parked_until IS NOT NULL AND parked_until <= $1") + `
			UNION ALL
			` + branch("leased AND lease_expires <= $1") + `
			ORDER BY priority DESC, ord OFFSET 0
		), candidates AS (
			SELECT * FROM available
			WHERE (coalesce(array_length($2::text[], 1), 0) = 0 OR business_line = ANY ($2))
			  AND ($3::text = '' OR session_id = $3)
			  AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_session_slot(session_id) AND f.state <> '')
		)`)
	return queuePlan{
		claim: candidates + q.q(takeLeaseSQL),
		peek:  candidates + ` SELECT session_id, business_line, priority FROM candidates ORDER BY priority DESC, ord LIMIT 1`,
	}
}

// 每次只对当前候选取行锁。若行已被锁住或其类别和就绪状态发生变化，继续取下一行。
const takeLeaseSQL = `, pick AS (
		SELECT locked.session_id, locked.since FROM candidates c
		CROSS JOIN LATERAL (
			SELECT w.session_id, CASE WHEN w.leased THEN w.lease_expires ELSE w.ready_at END AS since
			FROM work_items w
			WHERE w.session_id = c.session_id AND w.ord = c.ord
			  AND w.priority = c.priority AND w.business_line = c.business_line
			  AND ((NOT w.leased AND (w.parked_until IS NULL OR w.parked_until <= $1))
				   OR (w.leased AND w.lease_expires <= $1))
			FOR UPDATE SKIP LOCKED
		) locked
		ORDER BY c.priority DESC, c.ord LIMIT 1
	)
	UPDATE work_items w SET leased = true, holder = $4, token = nextval('work_seq'),
		lease_expires = $5, dirty = false
	FROM pick WHERE w.session_id = pick.session_id
	RETURNING w.session_id, w.token, w.lease_expires, w.business_line, w.priority, pick.since`

func claimArgs(holder string, now time.Time, ttl time.Duration, p workqueue.Pool) []any {
	return []any{now, p.BusinessLines, p.SessionID, holder, now.Add(ttl)}
}

func (q *Queue) Claim(ctx context.Context, holder string, ttl time.Duration, p workqueue.Pool) (*workqueue.Lease, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return nil, fmt.Errorf("pgqueue: claim requires a standalone transaction: %w", err)
	}
	if p.SessionID != "" {
		if err := pg.CheckSlotFence(ctx, q.pool, p.SessionID); err != nil {
			return nil, err
		}
	}
	now := q.clock.Now()
	l := &workqueue.Lease{Holder: holder}
	var prio int16
	var since time.Time
	err := q.pool.QueryRow(ctx, q.plan(p.MinPriority).claim, claimArgs(holder, now, ttl, p)...).Scan(&l.SessionID, &l.Token, &l.Expires, &l.Class.BusinessLine, &prio, &since)
	l.Waited = max(now.Sub(since), 0)
	l.Class.Priority = workqueue.Priority(prio)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, workqueue.ErrEmpty
	}
	if err != nil {
		return nil, pg.SlotError(err)
	}
	return l, nil
}

// returnedPriority 是归还时的优先级，规则同 workqueue.ReturnedClass；bl 与 prio 是持有者给的业务线与优先级的参数。
// SET 中的列引用读的是更新前的值。
func returnedPriority(bl, prio string) string {
	return fmt.Sprintf(`CASE WHEN dirty AND priority = %d AND %s::smallint = %d AND business_line = %s::text THEN priority ELSE %s::smallint END`,
		workqueue.Resumed, prio, workqueue.Background, bl, prio)
}

// held 是"租约仍有效"的条件，参数 $1 session_id、$2 token、$3 now。
const held = `session_id = $1 AND leased AND token = $2 AND lease_expires > $3`

func tokenArg(tok uint64) (int64, error) {
	if tok > math.MaxInt64 {
		return 0, workqueue.ErrLeaseLost
	}
	return int64(tok), nil
}

func (q *Queue) Renew(ctx context.Context, l *workqueue.Lease, ttl time.Duration) error {
	tok, err := tokenArg(l.Token)
	if err != nil {
		return err
	}
	now := q.clock.Now()
	tag, err := pg.Exec(ctx, q.pool, q.q(`UPDATE work_items SET lease_expires = $4 WHERE `+held),
		l.SessionID, tok, now, now.Add(ttl))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return workqueue.ErrLeaseLost
	}
	l.Expires = now.Add(ttl)
	return nil
}

func (q *Queue) Park(ctx context.Context, l *workqueue.Lease, until time.Time) error {
	tok, err := tokenArg(l.Token)
	if err != nil {
		return err
	}
	txCtx, tx, joined, err := q.begin(ctx, l.SessionID)
	if err != nil {
		return err
	}
	if !joined {
		defer func() { _ = tx.Rollback(txCtx) }()
	}
	now := q.clock.Now()
	if q.table == Sessions && until.After(now.Add(q.horizon)) {
		tag, err := tx.Exec(txCtx, `WITH moved AS (
			DELETE FROM work_items WHERE `+held+` AND NOT dirty RETURNING session_id)
			INSERT INTO work_dues (session_id, business_line, priority, ord, due_at)
			SELECT session_id, $5, $6, nextval('work_seq'), $4 FROM moved
			ON CONFLICT (session_id) DO UPDATE SET business_line = EXCLUDED.business_line,
			priority = EXCLUDED.priority, ord = EXCLUDED.ord, due_at = EXCLUDED.due_at`,
			l.SessionID, tok, now, until, l.Class.BusinessLine, int16(l.Class.Priority))
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			if joined {
				return nil
			}
			return tx.Commit(txCtx)
		}
	}
	var parkUser string
	if q.table == Sessions {
		// 远期停放已移出 work_items。近期停放同样释放名额，租约期间的唤醒除外。
		parkUser = "admission_user = CASE WHEN dirty THEN admission_user END, "
	}
	tag, err := tx.Exec(txCtx, q.q(`
		UPDATE work_items SET `+parkUser+`leased = false, ord = nextval('work_seq'),
			parked_until = CASE WHEN dirty THEN NULL ELSE $4::timestamptz END,
			ready_at = CASE WHEN dirty THEN $3 ELSE $4::timestamptz END, dirty = false,
			business_line = $5, priority = `+returnedPriority("$5", "$6")+`
		WHERE `+held), l.SessionID, tok, now, until, l.Class.BusinessLine, int16(l.Class.Priority))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return workqueue.ErrLeaseLost
	}
	if joined {
		return nil
	}
	return tx.Commit(txCtx)
}

func (q *Queue) Release(ctx context.Context, l *workqueue.Lease, done bool) error {
	tok, err := tokenArg(l.Token)
	if err != nil {
		return err
	}
	now := q.clock.Now()
	if done {
		condition := "NOT dirty"
		args := []any{l.SessionID, tok, now}
		if q.table == Sessions && l.HandledThrough > 0 && l.HandledThrough <= math.MaxInt64 {
			condition = "(NOT dirty OR wake_seq <= $4)"
			args = append(args, int64(l.HandledThrough))
		}
		tag, err := pg.Exec(ctx, q.pool, q.q(`DELETE FROM work_items WHERE `+held+` AND `+condition), args...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			return nil
		}
	}
	tag, err := pg.Exec(ctx, q.pool, q.q(`
		UPDATE work_items SET leased = false, dirty = false, parked_until = NULL, ord = nextval('work_seq'),
			business_line = $4, priority = `+returnedPriority("$4", "$5")+`, ready_at = $3
		WHERE `+held), l.SessionID, tok, now, l.Class.BusinessLine, int16(l.Class.Priority))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return workqueue.ErrLeaseLost
	}
	return nil
}

func (q *Queue) Depths(ctx context.Context) ([]workqueue.Depth, error) {
	now := q.clock.Now()
	rows, err := q.pool.Query(ctx, q.q(`
		SELECT business_line, priority, count(*), min(since) FROM (
			SELECT business_line, priority, ready_at AS since FROM work_items
				WHERE NOT leased AND parked_until IS NULL
				  AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_session_slot(session_id) AND f.state <> '')
			UNION ALL
			SELECT business_line, priority, ready_at AS since FROM work_items
				WHERE NOT leased AND parked_until IS NOT NULL AND parked_until <= $1
				  AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_session_slot(session_id) AND f.state <> '')
			UNION ALL
			SELECT business_line, priority, lease_expires AS since FROM work_items
				WHERE leased AND lease_expires <= $1
				  AND NOT EXISTS (SELECT 1 FROM slot_fences f WHERE f.slot = yanshi_session_slot(session_id) AND f.state <> '')
		) AS claimable
		GROUP BY business_line, priority`), now)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (workqueue.Depth, error) {
		var d workqueue.Depth
		var prio int16
		var oldest time.Time
		err := r.Scan(&d.Class.BusinessLine, &prio, &d.Ready, &oldest)
		d.Class.Priority, d.OldestWait = workqueue.Priority(prio), max(now.Sub(oldest), 0)
		return d, err
	})
}

func (q *Queue) Remove(ctx context.Context, sessionID string) error {
	txCtx, tx, joined, err := q.begin(ctx, sessionID)
	if err != nil {
		return err
	}
	if !joined {
		defer func() { _ = tx.Rollback(txCtx) }()
	}
	if _, err := tx.Exec(txCtx, q.q(`DELETE FROM work_items WHERE session_id = $1`), sessionID); err != nil {
		return err
	}
	if q.table == Sessions {
		if _, err := tx.Exec(txCtx, `DELETE FROM work_dues WHERE session_id = $1`, sessionID); err != nil {
			return err
		}
	}
	if joined {
		return nil
	}
	return tx.Commit(txCtx)
}

func (q *Queue) Peek(ctx context.Context, p workqueue.Pool) (*workqueue.Lease, error) {
	l := &workqueue.Lease{}
	err := q.pool.QueryRow(ctx, q.plan(p.MinPriority).peek,
		q.clock.Now(), p.BusinessLines, p.SessionID).Scan(&l.SessionID, &l.Class.BusinessLine, &l.Class.Priority)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, workqueue.ErrEmpty
	}
	return l, err
}

// UsesPool 让原子日志装配拒绝跨库队列，防止误用队列的事务写另一库日志。
func (q *Queue) UsesPool(pool *pgxpool.Pool) bool { return q.pool == pool }
