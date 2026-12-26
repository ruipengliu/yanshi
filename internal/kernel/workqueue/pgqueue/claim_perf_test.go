package pgqueue

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestClaimUsesPartialIndexesAndSuppressesLeasedNotify(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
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

	var planJSON []byte
	err := pool.QueryRow(ctx, `
		EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
		WITH ready AS (
			SELECT session_id, priority, ord, ready_at AS since FROM work_items
			WHERE NOT leased AND parked_until IS NULL
			  AND priority >= $1
			  AND ($3::text = '' OR session_id = $3)
			  AND (coalesce(array_length($2::text[], 1), 0) = 0 OR business_line = ANY ($2::text[]))
			ORDER BY priority DESC, ord LIMIT 1
			FOR UPDATE SKIP LOCKED),
		parked AS (
			SELECT session_id, priority, ord, ready_at AS since FROM work_items
			WHERE NOT leased AND parked_until IS NOT NULL AND parked_until <= $4
			  AND priority >= $1
			  AND ($3::text = '' OR session_id = $3)
			  AND (coalesce(array_length($2::text[], 1), 0) = 0 OR business_line = ANY ($2::text[]))
			ORDER BY priority DESC, ord LIMIT 1
			FOR UPDATE SKIP LOCKED),
		expired AS (
			SELECT session_id, priority, ord, lease_expires AS since FROM work_items
			WHERE leased AND lease_expires <= $4
			  AND priority >= $1
			  AND ($3::text = '' OR session_id = $3)
			  AND (coalesce(array_length($2::text[], 1), 0) = 0 OR business_line = ANY ($2::text[]))
			ORDER BY priority DESC, ord LIMIT 1
			FOR UPDATE SKIP LOCKED)
		SELECT session_id, since FROM (
			SELECT session_id, priority, ord, since FROM ready
			UNION ALL SELECT session_id, priority, ord, since FROM parked
			UNION ALL SELECT session_id, priority, ord, since FROM expired
		) AS c ORDER BY priority DESC, ord LIMIT 1`,
		int16(0), []string(nil), "", clk.Now()).Scan(&planJSON)
	if err != nil {
		t.Fatal(err)
	}
	var root []struct {
		Plan struct {
			SharedHitBlocks int `json:"Shared Hit Blocks"`
		} `json:"Plan"`
	}
	if err := json.Unmarshal(planJSON, &root); err != nil {
		t.Fatal(err)
	}
	if len(root) == 0 || root[0].Plan.SharedHitBlocks > 64 {
		t.Fatalf("expected O(1) buffer hits with 4000 non-claimable rows, got plan: %s", planJSON)
	}
	t.Logf("claim EXPLAIN shared hit blocks with 4000 non-claimable rows: %d", root[0].Plan.SharedHitBlocks)

	// 直接解释生产查询。跳过唯一的一条就绪项后，不应继续扫描四千条未到期记录。
	err = pool.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+atCapacitySQL,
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
