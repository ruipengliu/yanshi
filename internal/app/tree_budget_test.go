package app_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/extloop"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/shard"
	"yanshi/internal/workqueue"
)

func TestManagedTreeBudget(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	var defs []*agentdef.Def
	for _, name := range []string{"parent", "left", "right", "leaf"} {
		def := &agentdef.Def{Name: name, Version: "1", Loop: &agentdef.LoopRef{Server: "main"}, Context: agentdef.Context{Scope: agentdef.ScopeRun}}
		def.Delegation.MaxDepth = 4
		def.Capabilities = []string{"agent:*", "read"}
		defs = append(defs, def)
	}
	agents, err := agentdef.NewRegistry(defs...)
	executionMust(t, err)
	var core *app.Core
	sessions := map[string]string{}
	mux := v2DecideMux(func(ctx context.Context, r *v1.DecideRequest) (*v1.Proposal, error) {
		st, err := core.Service.Load(ctx, r.SessionId)
		if err != nil {
			return nil, err
		}
		name := st.Agent.Name
		sessions[name] = r.SessionId
		p := &v1.Proposal{ProposalId: fmt.Sprintf("p-%s-%d", name, r.StateRev), ExecId: r.ExecId, ExecEpoch: r.ExecEpoch, ExpectedStateRev: r.StateRev, ConsumedSeq: r.FactsThrough, Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS, Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS}}
		if r.StateRev != 0 {
			p.Control.Kind = v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE
			return p, nil
		}
		versions := map[string]string{}
		for _, cp := range r.Capabilities {
			versions[cp.CapabilityId] = cp.CapabilityVersion
		}
		child := func(target string) *v1.EffectIntent {
			return makeBoundIntent(t, target, v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION, "agent__"+target, versions["agent__"+target], target, "task", map[string]string{"agent": target, "task": "task"})
		}
		switch name {
		case "parent":
			p.Intents = []*v1.EffectIntent{child("left"), child("right")}
		case "left":
			p.Intents = []*v1.EffectIntent{child("leaf")}
		default:
			p.Intents = []*v1.EffectIntent{makeBoundIntent(t, "call", v1.EffectKind_EFFECT_KIND_CAPABILITY, "read", versions["read"], "receiver", "item", map[string]string{"item": "a"})}
		}
		return p, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Result(), nil
	})}
	loops := extloop.NewRegistry([]extloop.Server{{Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://tree.test"}}, hc)
	calls := 0
	receiver := capability.Func{S: capability.Spec{Name: "read", ReadOnly: true, Risk: v1.Risk_RISK_LOW}, Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
		calls++
		return model.TextBlocks("ok"), nil
	}}
	locator := splitLocator(t)
	parts := map[int]app.Stores{0: app.MemoryShard(clk, locator), 1: app.MemoryShard(clk, locator)}
	stores, err := app.Sharded(t.Context(), locator, parts, app.ShardOptions{DeterministicQueues: true})
	executionMust(t, err)
	core = app.NewCore(stores, app.Options{Clock: clk, IDs: ids.Sequential, Agents: agents, Loops: loops, Blobs: artifact.NewMemBlobs(), ManagedCallLimits: map[string]int64{"biz": 1}, Local: []capability.Capability{receiver}, AcceptRelay: func(bl, dest string) bool {
		return bl == "biz" && (dest == "biz/main" || dest == "receiver" || dest == "leaf")
	}})
	ctx := t.Context()
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "parent"})
	executionMust(t, err)
	sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("go"))
	executionMust(t, err)
	worker := runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil))
	for range 70 {
		did, err := worker.Step(ctx)
		executionMust(t, err)
		if !did {
			break
		}
	}
	if len(sessions) != 4 || calls != 1 {
		t.Fatalf("sessions=%v deliveries=%d", sessions, calls)
	}
	locations := map[int]bool{}
	for name, id := range sessions {
		loc, err := locator.Locate(shard.Target{Kind: shard.SessionData, Key: id})
		executionMust(t, err)
		locations[loc] = true
		st, err := core.Service.Load(ctx, id)
		executionMust(t, err)
		if len(st.Executions) != 1 {
			t.Fatalf("missing execution for %s", name)
		}
		for _, ex := range st.Executions {
			if ex.RootExecID != sub.RunID || name != "parent" && ex.ExecID == sub.RunID {
				t.Fatalf("wrong root for %s", name)
			}
		}
	}
	if len(locations) != 2 {
		t.Fatalf("expected both shards: %v", sessions)
	}
	owner, err := locator.Locate(shard.Target{Kind: shard.EndUser, Key: "user"})
	executionMust(t, err)
	b, err := parts[owner].Budgets.GetBudget(ctx, "biz", "user", sub.RunID)
	executionMust(t, err)
	if b.Consumed["calls"] != 1 || b.RootSessionID != sid {
		t.Fatal("missing tree reservation")
	}
}
