package janitor_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func pgTierCleanupCore(t *testing.T, maxConns int32) (*wiring.Kernel, *clock.Fake) {
	t.Helper()
	pool, notifier := pgtest.Fresh(t)
	cfg := pool.Config()
	cfg.MaxConns = maxConns
	limited, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(limited.Close)
	clk := clock.NewFake(time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC))
	return wiring.New(pgwiring.Postgres(limited, notifier, clk), wiring.Options{
		Clock:  clk,
		Limits: wiring.LimitOptions{EndUserGrace: time.Hour},
	}), clk
}

func TestExpiredEndUserBarrierPGCleanupSharesTransaction(t *testing.T) {
	// 迁移与装配受并行测试负载影响，不应占用被测操作的期限；单连接自锁仍须在十秒内失败。
	core, clk := pgTierCleanupCore(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := core.Service.DeleteEndUser(ctx, "bl", "u"); err != nil {
		t.Fatal(err)
	}
	j := core.Janitor("j", nil, nil, 0)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	for _, bl := range []string{"bl", "other"} {
		if err := core.Stores.Tiers.Put(ctx, bl, "u", "pro", clk.Now()); err != nil {
			t.Fatal(err)
		}
	}
	failed := errors.New("another holder failed")
	fail := true
	j.EndUserData = append(j.EndUserData, lifecycle.EndUserHolder{Name: "failure", Delete: func(context.Context, string, string) error {
		if fail {
			return failed
		}
		return nil
	}})
	clk.Advance(time.Hour)
	// 只有一个连接：回调若另借连接而不沿用逐 EndUser 事务，这里会超时。
	if err := j.Sweep(ctx); !errors.Is(err, failed) {
		t.Fatalf("cleanup failure = %v", err)
	}
	if tier, err := core.Stores.Tiers.Get(ctx, "bl", "u"); err != nil || tier != "pro" {
		t.Fatalf("failed cleanup did not roll back tier deletion: %q, %v", tier, err)
	}
	if _, err := core.Stores.Deletions.GetEndUser(ctx, "bl", "u"); err != nil {
		t.Fatalf("failed cleanup removed barrier: %v", err)
	}
	fail = false
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if tier, err := core.Stores.Tiers.Get(ctx, "bl", "u"); err != nil || tier != "" {
		t.Fatalf("retry left tier: %q, %v", tier, err)
	}
	if _, err := core.Stores.Deletions.GetEndUser(ctx, "bl", "u"); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatalf("retry retained barrier: %v", err)
	}
	if tier, err := core.Stores.Tiers.Get(ctx, "other", "u"); err != nil || tier != "pro" {
		t.Fatalf("cleanup crossed business line: %q, %v", tier, err)
	}
}

func TestExpiredEndUserBarrierPGInvalidatesCacheAfterCommit(t *testing.T) {
	core, clk := pgTierCleanupCore(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := core.Service.DeleteEndUser(ctx, "bl", "u"); err != nil {
		t.Fatal(err)
	}
	j := core.Janitor("j", nil, nil, 0)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if err := core.Stores.Tiers.Put(ctx, "bl", "u", "pro", clk.Now()); err != nil {
		t.Fatal(err)
	}
	reads := 0
	j.EndUserData = append(j.EndUserData, lifecycle.EndUserHolder{Name: "concurrent_read", Delete: func(_ context.Context, bl, eu string) error {
		// 另一连接只看已提交数据；故意在清理事务提交前回填旧档位。
		tier, err := core.Service.Tiers.Get(ctx, bl, eu)
		if err != nil {
			return err
		}
		if tier != "pro" {
			t.Fatalf("pre-commit read = %q, want old tier", tier)
		}
		reads++
		return nil
	}})
	clk.Advance(time.Hour)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if tier, err := core.Service.Tiers.Get(ctx, "bl", "u"); err != nil || tier != "" || reads != 1 {
		t.Fatalf("cache retained pre-commit tier: %q, %v, reads %d", tier, err, reads)
	}
}

func TestExpiredEndUserBarrierRescansLateWrites(t *testing.T) {
	pool, notifier := pgtest.Fresh(t)
	cfg := pool.Config()
	cfg.MaxConns = 1
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	limited, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(limited.Close)
	clk := clock.NewFake(time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC))
	at := clk.Now()
	stores := pgwiring.Postgres(limited, notifier, clk)
	core := wiring.New(stores, wiring.Options{
		Clock: clk,
		Security: wiring.SecurityOptions{
			IdentityDomain: func(bl string) (string, bool) {
				return "corp", bl == "bl" || bl == "reader"
			},
		},
		Limits: wiring.LimitOptions{EndUserGrace: time.Hour},
	})
	const bl, eu = "bl", "u"
	scope := node.Scope{BusinessLine: bl, EndUser: eu}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	write := func(id string) {
		t.Helper()
		_, _, err := stores.Dir.Register(ctx, node.Info{Scope: scope, NodeID: id, Label: id})
		must(err)
		must(stores.Grants.Create(ctx, &grant.Grant{ID: "grant_" + id, EndUser: eu, From: bl, To: "reader", Scopes: []grant.Scope{"docs"}, CreatedAt: at}))
		must(stores.Push.Register(ctx, &notify.Device{BusinessLine: bl, EndUser: eu, DeviceID: id, Token: "token"}, at))
		must(stores.Usage.Record(ctx, &usage.Entry{ID: id, BusinessLine: bl, EndUser: eu, Kind: usage.Model,
			Cost: 7, InputTokens: 3, At: at}))
	}
	checkCleared := func(wantCost int64, wantCalls int) {
		t.Helper()
		if nodes, err := stores.Dir.List(ctx, scope); err != nil || len(nodes) != 0 {
			t.Errorf("named nodes remain: %d, %v", len(nodes), err)
		}
		if grants, err := stores.Grants.List(ctx, bl, eu); err != nil || len(grants) != 0 {
			t.Errorf("named grants remain: %d, %v", len(grants), err)
		}
		if push, err := stores.Push.List(ctx, bl, eu); err != nil || len(push) != 0 {
			t.Errorf("named push rows remain: %d, %v", len(push), err)
		}
		var namedEntries, namedHourly, anonEntries int
		var hourlyCost int64
		must(limited.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM usage_entries WHERE business_line = $1 AND end_user = $2),
			       (SELECT count(*) FROM usage_hourly WHERE business_line = $1 AND end_user = $2),
			       (SELECT count(*) FROM usage_entries WHERE business_line = $1 AND end_user = $3),
			       (SELECT COALESCE(sum(cost), 0)::bigint FROM usage_hourly WHERE business_line = $1 AND end_user = $3)
		`, bl, eu, usage.Anonymous).Scan(&namedEntries, &namedHourly, &anonEntries, &hourlyCost))
		if namedEntries != 0 || namedHourly != 0 || anonEntries != wantCalls || hourlyCost != wantCost {
			t.Errorf("usage: named entries %d, named hourly %d, anonymous entries %d, anonymous cost %d",
				namedEntries, namedHourly, anonEntries, hourlyCost)
		}
	}
	write("initial")
	_, err = core.Service.DeleteEndUser(ctx, bl, eu)
	must(err)
	checkCleared(7, 1)
	j := core.Janitor("j", nil, nil, 0)
	must(j.Sweep(ctx))
	// 直接写入存储，模拟写方在复查屏障前退出。
	write("late")
	clk.Advance(time.Hour)
	must(j.Sweep(ctx))
	checkCleared(14, 2)
	if _, err := stores.Deletions.GetEndUser(ctx, bl, eu); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatalf("expired barrier left behind: %v", err)
	}
}
