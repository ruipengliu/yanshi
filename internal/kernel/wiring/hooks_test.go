package wiring

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type batchStubOutbox struct {
	outbox.Store
	pruned        int
	err           error
	maintainCalls int
}

func (b *batchStubOutbox) Maintain(context.Context, clock.Clock, int) error {
	b.maintainCalls++
	return b.err
}

func (b *batchStubOutbox) MaintainBatch(context.Context, clock.Clock, int) (int, error) {
	return b.pruned, b.err
}

type legacyStubOutbox struct {
	outbox.Store
	called int
	err    error
}

func (l *legacyStubOutbox) Maintain(context.Context, clock.Clock, int) error {
	l.called++
	return l.err
}

func TestRoutedOutboxMaintainBatch(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	loc, err := shard.ParseDeployment([]byte(`{
		"version": "v1",
		"table": {"shards": [0, 1], "ranges": [{"first": 0, "last": 511, "shard": 0}, {"first": 512, "last": 1023, "shard": 1}]}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	s0 := Memory(clk)
	s1 := Memory(clk)
	b0 := &batchStubOutbox{Store: s0.Outbox, pruned: 350}
	b1 := &batchStubOutbox{Store: s1.Outbox, pruned: 700}
	s0.Outbox = b0
	s1.Outbox = b1

	sharded, err := Sharded(ctx, loc, map[int]Stores{0: s0, 1: s1}, ShardOptions{})
	if err != nil {
		t.Fatal(err)
	}
	bm, ok := sharded.Outbox.(interface {
		MaintainBatch(context.Context, clock.Clock, int) (int, error)
	})
	if !ok {
		t.Fatal("routedOutbox does not implement MaintainBatch")
	}
	total, err := bm.MaintainBatch(ctx, clk, 1000)
	if err != nil || total != 1050 {
		t.Fatalf("MaintainBatch = %d, %v, want 1050, nil", total, err)
	}

	// 验证未实现 MaintainBatch 的分片会回退到 Maintain 且不破坏汇总。
	leg := &legacyStubOutbox{Store: Memory(clk).Outbox}
	s1.Outbox = leg
	shardedFallback, err := Sharded(ctx, loc, map[int]Stores{0: s0, 1: s1}, ShardOptions{})
	if err != nil {
		t.Fatal(err)
	}
	total, err = shardedFallback.Outbox.(interface {
		MaintainBatch(context.Context, clock.Clock, int) (int, error)
	}).MaintainBatch(ctx, clk, 1000)
	if err != nil || total != 350 || leg.called != 1 {
		t.Fatalf("fallback MaintainBatch = %d, %v (called=%d), want 350, nil (called=1)", total, err, leg.called)
	}

	// 验证任一分片出错时错误向上传播。
	boom := errors.New("prune failed")
	b0.err = boom
	if _, err := bm.MaintainBatch(ctx, clk, 1000); !errors.Is(err, boom) {
		t.Fatalf("expected error %v, got %v", boom, err)
	}
}

func TestStoresOptionalHooksAndPooledHTTPClient(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	stores := Memory(clk)

	txCalled := false
	stores.ExecutionTx = func(_ context.Context, _ lifecycle.Scope, _ func(context.Context, service.ExecutionStores) error) error {
		txCalled = true
		return nil
	}
	watchCalled := false
	stores.AuthorityWatch = func(context.Context, string, string) policy.AuthorityWatch {
		watchCalled = true
		return policy.AuthorityWatch{Poll: func() bool { return false }, Stop: func() {}, Trusted: true}
	}

	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl",
		ID:           "t1",
		Version:      "v1",
		Default:      true,
		Decider:      target.DeciderEndpoint{URL: "http://127.0.0.1:9"},
	})
	if err != nil {
		t.Fatal(err)
	}

	k := New(stores, Options{Clock: clk, Targets: reg})

	if k.Service.ExecutionTransaction == nil {
		t.Fatal("expected ExecutionTransaction hook to be wired")
	}
	if err := k.Service.ExecutionTransaction(t.Context(), lifecycle.Scope{SessionID: "sid"}, nil); err != nil || !txCalled {
		t.Fatalf("ExecutionTx hook not called (err=%v, called=%v)", err, txCalled)
	}
	if k.Service.Policy == nil || k.Service.Policy.WatchAuthority == nil {
		t.Fatal("expected AuthorityWatch hook to be wired")
	}
	w := k.Service.Policy.WatchAuthority(t.Context(), "sid", "eu")
	if !watchCalled || !w.Trusted {
		t.Fatalf("AuthorityWatch hook not invoked as expected (called=%v, trusted=%v)", watchCalled, w.Trusted)
	}

	// 验证未传入 opts.HTTPClient 时 targetDirectory 使用共享连接池且禁止自动重定向。
	if k.Options().HTTPClient != nil {
		t.Fatal("wiring.New must not mutate opts.HTTPClient")
	}
	if k.targets.http != defaultTargetHTTPClient {
		t.Fatal("expected targetDirectory to share defaultTargetHTTPClient")
	}
	tr, ok := k.targets.http.Transport.(*http.Transport)
	if !ok || tr.MaxIdleConns != 256 || tr.MaxIdleConnsPerHost != 64 || tr.IdleConnTimeout != 90*time.Second {
		t.Fatalf("unexpected pooled transport config: %+v", tr)
	}
	if err := k.targets.http.CheckRedirect(nil, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Fatalf("CheckRedirect = %v, want http.ErrUseLastResponse", err)
	}
	loop, ok, err := k.targets.ExecutionLoop("bl", "t1", "v1")
	if err != nil || !ok {
		t.Fatalf("ExecutionLoop failed: ok=%v err=%v", ok, err)
	}
	if got := loop.(*targetLoopClient).client.HTTP; got != defaultTargetHTTPClient {
		t.Fatalf("decider.Client.HTTP = %p, want defaultTargetHTTPClient %p", got, defaultTargetHTTPClient)
	}

	// 验证 LeaseTTL == 0 时保留 Heartbeat == 0（确定性模拟依赖）。
	ctrl := k.ControllerConfig("c1", nil, nil)
	if ctrl.Heartbeat != 0 {
		t.Fatalf("Heartbeat = %v, want 0 when LeaseTTL == 0", ctrl.Heartbeat)
	}
}
