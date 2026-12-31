package wiring

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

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
}
