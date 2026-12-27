package pgqueue

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestClaimUsesPartialIndexesAndSuppressesLeasedNotify(t *testing.T) {
	ctx := t.Context()
	// 其他用例的长事务会保留旧索引项，DDL 也会刷新本连接的系统目录缓存。
	pool, _ := pgtest.FreshDatabase(t)
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	q := New(pool, clk, Sessions)

	// 写入 2000 条活跃租约与 2000 条未到期停放项（ord 均早于就绪项），验证认领不会扫描它们。
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items (session_id, leased, holder, token, lease_expires, ord, business_line, priority, ready_at, admission_user)
		SELECT 'leased-' || i, true, 'w', i, $1, nextval('work_seq'), 'bench', 2, $2, decode(lpad(to_hex(i), 64, '0'), 'hex')
		FROM generate_series(1, 2000) i`, clk.Now().Add(time.Minute), clk.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items (session_id, leased, parked_until, ord, business_line, priority, ready_at)
		SELECT 'parked-' || i, false, $1, nextval('work_seq'), 'bench', 2, $2
		FROM generate_series(1, 2000) i`, clk.Now().Add(time.Minute), clk.Now()); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, "ses_v1_000_000_ready", workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE work_items`); err != nil {
		t.Fatal(err)
	}

	assertClaimPlan(t, q, 1, workqueue.Background)
	var planJSON []byte
	var root []struct {
		Plan struct {
			SharedHitBlocks int `json:"Shared Hit Blocks"`
		} `json:"Plan"`
	}

	// 直接解释生产查询。跳过唯一的一条就绪项后，不应继续扫描四千条未到期记录。
	err := pool.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+atCapacitySQL,
		"bench", int16(workqueue.Interactive), clk.Now(), 1).Scan(&planJSON)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(planJSON, &root); err != nil {
		t.Fatal(err)
	}
	if len(root) == 0 || root[0].Plan.SharedHitBlocks > 64 {
		t.Fatalf("admission scanned unavailable rows: %s", planJSON)
	}
	t.Logf("admission EXPLAIN shared hit blocks with 4000 non-claimable rows: %d", root[0].Plan.SharedHitBlocks)

	// 查找已占用名额的用户，2000 条活跃租约各有不同的标签。
	err = pool.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+userCapacitySQL,
		"bench", int16(workqueue.Interactive), workqueue.UserTag{31: 1}.Bytes(), "ses_v1_000_000_new", 0).Scan(&planJSON)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(planJSON, &root); err != nil {
		t.Fatal(err)
	}
	if len(root) == 0 || root[0].Plan.SharedHitBlocks > 64 {
		t.Fatalf("user admission scanned unrelated rows: %s", planJSON)
	}
	t.Logf("user admission EXPLAIN shared hit blocks with 4000 non-claimable rows: %d", root[0].Plan.SharedHitBlocks)

	// 大量可用项时仍应按优先级直接命中下一行，不能为排序扫描整个积压。
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items (session_id, ord, business_line, priority, ready_at)
		SELECT 'ses_v1_000_000_ready_' || i, nextval('work_seq'), 'bench', 2, $1
		FROM generate_series(2, 10000) i`, clk.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "ANALYZE work_items"); err != nil {
		t.Fatal(err)
	}
	assertClaimPlan(t, q, 10000, workqueue.Background)
	assertClaimPlan(t, q, 10000, workqueue.Interactive)
	// 交互池必须直接跳过低优先级积压，不能在归并后逐行过滤这些任务。
	if _, err := pool.Exec(ctx, `UPDATE work_items SET priority = 0 WHERE NOT leased AND parked_until IS NULL`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "VACUUM (ANALYZE, INDEX_CLEANUP ON) work_items"); err != nil {
		t.Fatal(err)
	}
	assertClaimPlan(t, q, 0, workqueue.Interactive)

	// 验证已租出项再次 Enqueue 只置 dirty，不发 TopicWork 通知。
	listenConn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer listenConn.Release()
	ch := q.notifier.Channel(pg.TopicWork, q.table)
	if _, err := listenConn.Exec(ctx, "LISTEN "+ch); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, "leased-1", workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if note, err := listenConn.Conn().WaitForNotification(waitCtx); err == nil && note != nil {
		t.Fatalf("unexpected TopicWork notification for already-leased row: %+v", note)
	}
}

type claimPlan struct {
	ActualRows int         `json:"Actual Rows"`
	Hits       int         `json:"Shared Hit Blocks"`
	Reads      int         `json:"Shared Read Blocks"`
	Plans      []claimPlan `json:"Plans"`
}

func (p claimPlan) blocks() int { return p.Hits + p.Reads }

// 独立后端第一次执行触发器会读取系统目录。分别约束首次的扫描、锁定和回表成本，
// 以及同一连接随后执行的整条 UPDATE（含写入与触发器），不让连接池调度决定测量口径。
func assertClaimPlan(t *testing.T, q *Queue, ready int, minimum workqueue.Priority) {
	t.Helper()
	ctx := t.Context()
	conn, err := pgx.ConnectConfig(ctx, q.pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	const maxBlocks = 64
	for _, mode := range []string{"cold", "force_custom_plan", "force_generic_plan"} {
		plan := explainClaim(t, conn, q, mode, minimum)
		if plan.ActualRows != min(ready, 1) {
			t.Fatalf("%s claimed %d, want %d", mode, plan.ActualRows, min(ready, 1))
		}
		// 父节点计数含其子节点，CTE 还会被引用，取最大分支以免重复计数。
		reads := 0
		for _, child := range plan.Plans {
			reads = max(reads, child.blocks())
		}
		t.Logf("production claim %s, priority >= %d, %d ready: read path %d, total %d shared blocks", mode, minimum, ready, reads, plan.blocks())
		if reads == 0 || reads > maxBlocks || (mode != "cold" && plan.blocks() > maxBlocks) {
			t.Errorf("claim %s with %d ready: read path %d, total %d blocks, budget %d", mode, ready, reads, plan.blocks(), maxBlocks)
		}
	}
}

func explainClaim(t *testing.T, conn *pgx.Conn, q *Queue, mode string, minimum workqueue.Priority) claimPlan {
	t.Helper()
	ctx := t.Context()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	const prefix = "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
	sql := prefix + q.plan(minimum).claim
	args := claimArgs("bench", q.clock.Now(), time.Minute, workqueue.Pool{})
	if mode != "cold" {
		if _, err := tx.Exec(ctx, "SET LOCAL plan_cache_mode = "+mode); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "PREPARE claim_"+mode+" AS "+q.plan(minimum).claim); err != nil {
			t.Fatal(err)
		}
		sql = prefix + "EXECUTE claim_" + mode + "('2026-01-01 00:00:00+00',NULL,'','bench','2026-01-01 00:01:00+00')"
		args = nil
	}
	var raw []byte
	if err := tx.QueryRow(ctx, sql, args...).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var root []struct{ Plan claimPlan }
	if err := json.Unmarshal(raw, &root); err != nil {
		t.Fatal(err)
	}
	if len(root) != 1 {
		t.Fatalf("unexpected plan: %s", raw)
	}
	return root[0].Plan
}

func TestClaimLocksOnlyWinnerAcrossReadyStates(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	clk := clock.NewFake(time.Unix(100, 0))
	q := New(pool, clk, Sessions)
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items (session_id, ord, parked_until, leased, lease_expires, ready_at)
        VALUES ('ses_v1_000_000_due', 1, $1, false, NULL, $1),
               ('ses_v1_000_000_expired', 2, NULL, true, $1, $1),
               ('ses_v1_000_000_ready', 3, NULL, false, NULL, $1)`, clk.Now()); err != nil {
		t.Fatal(err)
	}

	// 保持胜者未提交，另一连接仍应按顺序拿到另两种就绪项。
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var first string
	args := claimArgs("first", clk.Now(), time.Minute, workqueue.Pool{})
	if err := tx.QueryRow(ctx, q.plan(workqueue.Background).claim, args...).Scan(&first, nil, nil, nil, nil, nil); err != nil || first != "ses_v1_000_000_due" {
		t.Fatalf("first claim = %q, %v", first, err)
	}
	bounded, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for _, want := range []string{"ses_v1_000_000_expired", "ses_v1_000_000_ready"} {
		l, err := q.Claim(bounded, "next", time.Minute, workqueue.Pool{})
		if err != nil || l.SessionID != want {
			t.Fatalf("next claim = %+v, %v, want %s", l, err, want)
		}
	}
}

func TestClaimSkipsLongLockedPrefix(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	clk := clock.NewFake(time.Unix(100, 0))
	q := New(pool, clk, Sessions)
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items(session_id, ord, business_line, priority, ready_at)
		SELECT 'ses_v1_000_000_task_' || i, i, 'bl', 2, $1 FROM generate_series(1, 129) i`, clk.Now()); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT session_id FROM work_items WHERE ord <= 128 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	l, err := q.Claim(bounded, "worker", time.Minute, workqueue.Pool{})
	if err != nil || l.SessionID != "ses_v1_000_000_task_129" {
		t.Fatalf("lease after 128 locks = %+v, %v", l, err)
	}
}

func TestPeekAndClaimSkipDrainingAndFenced(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	clk := clock.NewFake(time.Unix(100, 0))
	for _, table := range []string{Sessions, Sandboxes, Janitor} {
		q := New(pool, clk, table)
		prefix := ""
		if table == Sandboxes {
			prefix = "sbx_"
		}
		for _, sid := range []string{"ses_v1_001_000_draining", "ses_v1_002_000_fenced", "ses_v1_000_000_available"} {
			if err := q.Enqueue(ctx, prefix+sid, workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := pool.Exec(ctx, `UPDATE slot_fences SET state = CASE WHEN slot=1 THEN 'draining' ELSE 'fenced' END WHERE slot IN (1,2)`); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{Sessions, Sandboxes, Janitor} {
		q := New(pool, clk, table)
		want := "ses_v1_000_000_available"
		if table == Sandboxes {
			want = "sbx_" + want
		}
		l, err := q.Peek(ctx, workqueue.Pool{})
		if err != nil || l.SessionID != want {
			t.Errorf("%s peek = %+v, %v", table, l, err)
		}
		l, err = q.Claim(ctx, "w", time.Minute, workqueue.Pool{})
		if err != nil || l.SessionID != want {
			t.Errorf("%s claim = %+v, %v", table, l, err)
		}
	}
}

func BenchmarkClaimWithLargeInflight(b *testing.B) {
	if os.Getenv("YANSHI_TEST_PG") == "" {
		b.Skip("YANSHI_TEST_PG not set")
	}
	ctx := context.Background()
	pool, _ := pgtest.Fresh(b)
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	q := New(pool, clk, Sessions)
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items (session_id, leased, holder, token, lease_expires, ord, business_line, priority, ready_at)
		SELECT 'leased-' || i, true, 'w', i, $1, nextval('work_seq'), 'bench', 2, $2
		FROM generate_series(1, 10000) i`, clk.Now().Add(time.Minute), clk.Now()); err != nil {
		b.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO work_items (session_id, leased, parked_until, ord, business_line, priority, ready_at)
		SELECT 'parked-' || i, false, $1, nextval('work_seq'), 'bench', 2, $2
		FROM generate_series(1, 10000) i`, clk.Now().Add(time.Minute), clk.Now()); err != nil {
		b.Fatal(err)
	}
	if err := q.Enqueue(ctx, "ses_v1_000_000_ready", workqueue.Class{BusinessLine: "bench", Priority: workqueue.Interactive}); err != nil {
		b.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE work_items`); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l, err := q.Claim(ctx, "bench", time.Minute, workqueue.Pool{})
		if err != nil {
			b.Fatal(err)
		}
		if err := q.Release(ctx, l, false); err != nil {
			b.Fatal(err)
		}
	}
}
