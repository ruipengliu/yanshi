package janitor_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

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
	stores := pgwiring.Postgres(limited, notifier, clk)
	core := wiring.New(stores, wiring.Options{
		Clock:  clk,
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
		_, _, err := stores.Nodes.Register(ctx, node.Info{Scope: scope, NodeID: id, Label: id})
		must(err)
	}
	checkCleared := func() {
		t.Helper()
		if nodes, err := stores.Nodes.List(ctx, scope); err != nil || len(nodes) != 0 {
			t.Errorf("named nodes remain: %d, %v", len(nodes), err)
		}
	}
	write("initial")
	_, err = core.Service.DeleteEndUser(ctx, bl, eu)
	must(err)
	checkCleared()
	j := core.Janitor("j", nil)
	must(j.Sweep(ctx))
	// 直接写入存储，模拟写方在复查屏障前退出。
	write("late")
	clk.Advance(time.Hour)
	must(j.Sweep(ctx))
	checkCleared()
	if _, err := stores.Deletions.GetEndUser(ctx, bl, eu); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatalf("expired barrier left behind: %v", err)
	}
}
