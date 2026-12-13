package janitor_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"yanshi/internal/agent/memory"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/httpapi"
	"yanshi/internal/lifecycle"
	"yanshi/internal/node"
	"yanshi/internal/notify"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/usage"
)

func pgTierCleanupCore(t *testing.T, maxConns int32) (*app.Core, *clock.Fake) {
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
	return app.NewCore(app.Postgres(limited, notifier, clk), app.Options{Clock: clk, EndUserGrace: time.Hour}), clk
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
	stores := app.Postgres(limited, notifier, clk)
	core := app.NewCore(stores, app.Options{Clock: clk, EndUserGrace: time.Hour})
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
		must(stores.Memories.Put(ctx, &memory.Memory{ID: id, BusinessLine: bl, EndUser: eu,
			Category: memory.Profile, Content: "data", CreatedAt: at, UpdatedAt: at}, nil))
		must(stores.Push.Register(ctx, &notify.Device{BusinessLine: bl, EndUser: eu, DeviceID: id, Token: "token"}, at))
		must(stores.Usage.Record(ctx, &usage.Entry{ID: id, BusinessLine: bl, EndUser: eu, Kind: usage.Model,
			Cost: 7, InputTokens: 3, At: at}))
	}
	checkCleared := func(wantCost int64, wantCalls int) {
		t.Helper()
		if nodes, err := stores.Dir.List(ctx, scope); err != nil || len(nodes) != 0 {
			t.Errorf("named nodes remain: %d, %v", len(nodes), err)
		}
		if mems, err := stores.Memories.List(ctx, eu, []memory.Scope{{BusinessLine: bl}}, memory.Everything, 10); err != nil || len(mems) != 0 {
			t.Errorf("named memories remain: %d, %v", len(mems), err)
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
	server := &httpapi.Server{Service: core.Service, Nodes: stores.Dir, Memory: core.Memory, Usage: stores.Usage}
	res := httptest.NewRecorder()
	server.Handler().ServeHTTP(res, httptest.NewRequestWithContext(ctx, http.MethodDelete, "/v1/end_users/u?business_line=bl", nil))
	if res.Code != http.StatusAccepted {
		t.Fatalf("account deletion = %d, %s", res.Code, res.Body.String())
	}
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
