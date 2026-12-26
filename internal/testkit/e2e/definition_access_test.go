package e2e

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func targetAccessOptions(t *testing.T, defs ...*target.Target) wiring.Options {
	t.Helper()
	reg, err := target.NewRegistry(defs...)
	if err != nil {
		t.Fatal(err)
	}
	return wiring.Options{
		Clock:      clock.Real{},
		Targets:    reg,
		HTTPClient: &http.Client{Transport: newScriptedV2Decider(nil, nil)},
		Blobs:      artifact.NewMemBlobs(),
		Security: wiring.SecurityOptions{
			NodeAuth:         node.InsecureDevAuth{},
			SessionKeySecret: []byte("e2e-definition-access-session-key-secret"),
		},
	}
}

func makeAccessTargets() []*target.Target {
	ep := target.DeciderEndpoint{URL: "http://e2e.decider.local", GuaranteeTier: decider.TierL0Mediated}
	return []*target.Target{
		{BusinessLine: "a", ID: "a-private", Version: "1", Decider: ep},
		{BusinessLine: "b", ID: "b-private", Version: "1", Decider: ep},
		{BusinessLine: "a", ID: "shared", Version: "1", Decider: ep, Capabilities: []string{"agent:*"}},
		{BusinessLine: "b", ID: "shared", Version: "1", Decider: ep, Capabilities: []string{"agent:*"}},
	}
}

func TestBusinessLineTargetAccess(t *testing.T) {
	t.Parallel()
	opts := targetAccessOptions(t, makeAccessTargets()...)
	core := wiring.New(wiring.Memory(opts.Clock), opts)
	for _, tc := range []struct{ line, own, foreign string }{
		{"a", "a-private", "b-private"},
		{"b", "b-private", "a-private"},
	} {
		t.Run(tc.line, func(t *testing.T) {
			testTargetEntrances(t, core, tc.line, tc.own, tc.foreign)
		})
	}
}

func testTargetEntrances(t *testing.T, core *wiring.Kernel, line, own, foreign string) {
	t.Helper()
	ctx := context.Background()
	for _, version := range []string{"", "1"} {
		for _, name := range []string{own, "shared", foreign} {
			req := service.CreateRequest{BusinessLine: line, EndUser: "u", TargetID: name, TargetVersion: version}
			for _, key := range []string{"", "key-" + name + "-" + version} {
				req.IdempotencyKey = key
				sid, err := core.Service.Create(ctx, req)
				if name == foreign {
					if !errors.Is(err, service.ErrInvalid) || sid != "" {
						t.Fatalf("create %s@%s with key %q: %q, %v", name, version, key, sid, err)
					}
				} else if err != nil || sid == "" {
					t.Fatalf("create %s@%s with key %q: %q, %v", name, version, key, sid, err)
				}
			}
		}
	}
	tools, err := core.Catalog.Tools(ctx, capability.Target{Scope: node.Scope{BusinessLine: line, EndUser: "u"}}, []string{"agent:*"})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range tools {
		names = append(names, tool.Spec.Name)
	}
	wantTools := []string{"agent__" + own, "agent__shared"}
	if !slices.Equal(names, wantTools) {
		t.Fatalf("delegate tools = %v, want %v", names, wantTools)
	}
	parent, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: line, EndUser: "u", TargetID: "shared"})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{own, "shared", foreign} {
		inv := &v2.Invoke{SessionId: parent, ExecId: "exec_parent", CallId: "call_" + name, Capability: name, ArgumentsJson: `{"task":"你好"}`}
		child, err := delegation.ChildSessionID(parent, inv.CallId, "u")
		if err != nil {
			t.Fatal(err)
		}
		if err := core.Delegator.Dispatch(ctx, delegation.NodeID(child), inv); err != nil {
			t.Fatal(err)
		}
		st, err := core.Store.Load(ctx, child)
		if err != nil {
			t.Fatal(err)
		}
		if name == foreign {
			if st.Created != nil {
				t.Fatalf("direct delegation created forbidden child %q", name)
			}
		} else if st.Created.GetBusinessLine() != line || st.Target.GetTargetId() != name || st.DelegatedExecID == "" {
			t.Fatalf("direct delegation did not submit to child %q: %+v", name, st.Created)
		}
	}
}

func TestWorkerContinuesSessionAfterTargetRemoved(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ep := target.DeciderEndpoint{URL: "http://e2e.decider.local", GuaranteeTier: decider.TierL0Mediated}
	opts := targetAccessOptions(t, &target.Target{BusinessLine: "a", ID: "a-private", Version: "1", Decider: ep})
	stores := wiring.Memory(opts.Clock)
	opts.HTTPClient = &http.Client{Transport: newScriptedV2Decider(stores.Log, nil)}
	core := wiring.New(stores, opts)
	req := service.CreateRequest{BusinessLine: "a", EndUser: "u", TargetID: "a-private", IdempotencyKey: "existing"}
	sid, err := core.Service.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	retired, err := target.NewRegistry(&target.Target{BusinessLine: "a", ID: "a-private", Version: "1", Retired: true, Decider: ep})
	if err != nil {
		t.Fatal(err)
	}
	opts.Targets = retired
	core = wiring.New(stores, opts)
	if got, replay, err := core.Service.CreateWithReplay(ctx, req); err != nil || !replay || got != sid {
		t.Fatalf("existing session replay: %q, %t, %v", got, replay, err)
	}
	req.IdempotencyKey = "new"
	if _, err := core.Service.Create(ctx, req); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("new session after removal: %v", err)
	}
	sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("继续"))
	if err != nil {
		t.Fatal(err)
	}
	w := runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil))
	for range 20 {
		if _, err := w.Step(ctx); err != nil {
			t.Fatal(err)
		}
		st, err := core.Store.Load(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		exec := st.Executions.Get(sub.ExecID)
		if exec != nil && exec.Status == session.ExecutionDone {
			return
		}
		if exec != nil && exec.Status == session.ExecutionFailed {
			t.Fatalf("existing session ended with %s", exec.Status)
		}
	}
	t.Fatal("existing session did not finish its execution")
}

func TestDelegationReplayAfterTargetRemoved(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ep := target.DeciderEndpoint{URL: "http://e2e.decider.local", GuaranteeTier: decider.TierL0Mediated}
	opts := targetAccessOptions(t,
		&target.Target{BusinessLine: "a", ID: "shared", Version: "1", Decider: ep, Capabilities: []string{"agent:*"}},
		&target.Target{BusinessLine: "a", ID: "a-private", Version: "1", Decider: ep},
	)
	stores := wiring.Memory(opts.Clock)
	core := wiring.New(stores, opts)
	parent, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "a", EndUser: "u", TargetID: "shared"})
	if err != nil {
		t.Fatal(err)
	}
	inv := &v2.Invoke{SessionId: parent, ExecId: "exec_parent", CallId: "call_child", Capability: "a-private", ArgumentsJson: `{"task":"继续"}`}
	child, err := delegation.ChildSessionID(parent, inv.CallId, "u")
	if err != nil {
		t.Fatal(err)
	}
	_, err = core.Service.Create(ctx, service.CreateRequest{
		SessionID: child, BusinessLine: "a", EndUser: "u", TargetID: "a-private",
		Parent: &v2.ParentRef{SessionId: parent, ExecId: inv.ExecId, EffectId: inv.CallId, Ancestors: []*v2.TargetRef{{TargetId: "shared", Version: "1"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	onlyShared, err := target.NewRegistry(
		&target.Target{BusinessLine: "a", ID: "shared", Version: "1", Decider: ep, Capabilities: []string{"agent:*"}},
		&target.Target{BusinessLine: "a", ID: "a-private", Version: "1", Retired: true, Decider: ep, AllowedModels: []string{"echo/any"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	opts.Targets = onlyShared
	core = wiring.New(stores, opts)
	if err := core.Delegator.Dispatch(ctx, delegation.NodeID(child), inv); err != nil {
		t.Fatal(err)
	}
	st, err := core.Store.Load(ctx, child)
	if err != nil {
		t.Fatal(err)
	}
	if st.DelegatedExecID == "" {
		t.Fatal("existing child did not receive its delegated input")
	}
}
