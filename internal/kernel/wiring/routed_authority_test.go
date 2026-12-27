package wiring_test

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation/pgrevocation"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

// 相同路由配置并不保证指向同一份用户数据。只有同一路由器能下推到本分片联合读取。
func TestRoutedAuthorityUsesExactDeletionStore(t *testing.T) {
	ctx := t.Context()
	loc := suiteLocator(t)
	clk := clock.Real{}
	newStores := func(left wiring.Stores) wiring.Stores {
		t.Helper()
		stores, err := wiring.Sharded(ctx, loc, map[int]wiring.Stores{0: left, 1: wiring.MemoryShard(clk, loc)}, wiring.ShardOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return stores
	}
	base, n := pgtest.Fresh(t)
	pool, err := pgxpool.NewWithConfig(ctx, base.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	left := wiring.MemoryShard(clk, loc)
	left.Deletions = pglifecycle.Deletions{Pool: pool, Notifier: n}
	left.Revocations = revocation.Protect(pgrevocation.Store{Pool: pool, Notifier: n}, left.Deletions)
	first := newStores(left)
	second := newStores(wiring.MemoryShard(clk, loc))
	if _, err := second.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "delete", RequestedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	check := func(d lifecycle.Deletions, want bool) {
		t.Helper()
		before := pool.Stat().AcquireCount()
		c := revocation.Checker{Store: first.Revocations, Deletions: d}
		revoked, reason, err := c.CheckAuthoritative(ctx, "bl", "u", []summary.SourceVersion{{Kind: "input", ID: "one"}})
		if err != nil || revoked != want || (reason == "end_user_deleted") != want {
			t.Fatalf("deleted=%t reason=%q err=%v", revoked, reason, err)
		}
		if got := pool.Stat().AcquireCount() - before; got != 1 {
			t.Errorf("acquired %d connections to user shard, want 1", got)
		}
	}
	check(first.Deletions, false)
	check(second.Deletions, true)
}
