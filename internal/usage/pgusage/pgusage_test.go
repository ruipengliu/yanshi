package pgusage_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"yanshi/internal/pg/pgtest"
	"yanshi/internal/usage"
	"yanshi/internal/usage/pgusage"
	"yanshi/internal/usage/usagetest"
)

func TestStore(t *testing.T) {
	usagetest.Run(t, func(t *testing.T) usage.Store {
		pool, _ := pgtest.Fresh(t)
		return pgusage.Store{Pool: pool}
	})
}

func TestAnonymizeLateRecordRemovesHourlyRow(t *testing.T) {
	ctx := context.Background()
	pool, _ := pgtest.Fresh(t)
	s := pgusage.Store{Pool: pool}
	usagetest.RunLateAnonymize(t, s)
	checkNoNamedHourly(t, ctx, s, "a", "x")
	var cost, input, output, millis int64
	if err := pool.QueryRow(ctx, `SELECT cost, input_tokens, output_tokens, sandbox_millis FROM usage_hourly
		WHERE business_line = 'a' AND end_user = '~' AND shard = 0`).Scan(&cost, &input, &output, &millis); err != nil || cost != 18 || input != 20 || output != 4 || millis != 5 {
		t.Fatalf("anonymous hour = (%d, %d, %d, %d), want (18, 20, 4, 5): %v", cost, input, output, millis, err)
	}
}

func checkNoNamedHourly(t *testing.T, ctx context.Context, s pgusage.Store, bl, eu string) {
	t.Helper()
	var count int
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM usage_hourly WHERE business_line = $1 AND end_user = $2`, bl, eu).Scan(&count); err != nil || count != 0 {
		t.Fatalf("named hourly rows for %s/%s = %d, want 0: %v", bl, eu, count, err)
	}
}

func TestDeleteEndUserPreservesConcurrentRecord(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := pgusage.Store{Pool: pool}
	at := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.Record(ctx, &usage.Entry{ID: "before", BusinessLine: "a", EndUser: "x", Kind: usage.Model, Cost: 7, At: at}))
	lock, err := pool.Begin(ctx)
	must(err)
	defer lock.Rollback(context.Background())
	_, err = lock.Exec(ctx, `SELECT id FROM usage_entries WHERE id = 'before' FOR UPDATE`)
	must(err)
	deleted := make(chan error, 1)
	go func() { deleted <- s.DeleteEndUser(ctx, "a", "x") }()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	// 等清理已取快照且堵在旧明细上，再提交同一个小时内的新明细和聚合。
	for {
		var blocked bool
		must(pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)))`, int32(lock.Conn().PgConn().PID())).Scan(&blocked))
		if blocked {
			break
		}
		select {
		case err := <-deleted:
			t.Fatalf("deletion finished before releasing the row lock: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	must(s.Record(ctx, &usage.Entry{ID: "late", BusinessLine: "a", EndUser: "x", Kind: usage.Model, Cost: 11, At: at}))
	must(lock.Commit(ctx))
	must(<-deleted)
	named, err := s.Spent(ctx, "a", "x", at, at.Add(time.Hour))
	must(err)
	if named != 11 {
		t.Fatalf("concurrent named spend = %d, want 11", named)
	}
	must(s.AnonymizeEntry(ctx, "x", "late"))
	checkNoNamedHourly(t, ctx, s, "a", "x")
	anonymous, err := s.Spent(ctx, "a", usage.Anonymous, at, at.Add(time.Hour))
	must(err)
	if anonymous != 18 {
		t.Fatalf("anonymous spend = %d, want 18", anonymous)
	}
}

// TestTotalsAreShardedAndSum：业务线合计分散在多个分片行上，Spent 求和后与逐条累加一致；EndUser 行不分片。
func TestTotalsAreShardedAndSum(t *testing.T) {
	ctx := context.Background()
	pool, _ := pgtest.Fresh(t)
	s := pgusage.Store{Pool: pool}
	at := time.Date(2026, 3, 1, 10, 30, 0, 0, time.UTC)
	var want int64
	for i := range 200 {
		cost := int64(i%7 + 1)
		want += cost
		if err := s.Record(ctx, &usage.Entry{ID: fmt.Sprintf("e%d", i), BusinessLine: "a", EndUser: fmt.Sprintf("u%d", i%3), Kind: usage.Model, Cost: cost, At: at}); err != nil {
			t.Fatal(err)
		}
	}
	var shards, userShards int
	if err := pool.QueryRow(ctx, `SELECT count(DISTINCT shard) FROM usage_hourly WHERE end_user = ''`).Scan(&shards); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM usage_hourly WHERE end_user <> '' AND shard <> 0`).Scan(&userShards); err != nil {
		t.Fatal(err)
	}
	if shards < 8 || userShards != 0 {
		t.Fatalf("total spread over %d shards (want most of 16); %d end-user rows off shard 0", shards, userShards)
	}
	hour := at.Truncate(time.Hour)
	if got, _ := s.Spent(ctx, "a", "", hour, hour.Add(time.Hour)); got != want {
		t.Fatalf("business line spent %d, want %d", got, want)
	}
	if err := s.DeleteEndUser(ctx, "a", "u1"); err != nil {
		t.Fatal(err)
	}
	checkNoNamedHourly(t, ctx, s, "a", "u1")
	if err := s.AnonymizeEntry(ctx, "u0", "e0"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Spent(ctx, "a", "", hour, hour.Add(time.Hour)); got != want {
		t.Fatalf("total changed by anonymization: %d, want %d", got, want)
	}
}
