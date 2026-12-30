package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestManagedTreeBudget(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) { testTreeBudget(t, backend) })
	}
}
func testTreeBudget(t *testing.T, backend string) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var arrivals atomic.Int32
	first, ready := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	clk := clock.NewFake(time.Unix(1700000000, 0))
	var defs []*target.Target
	for _, name := range []string{"parent", "left", "right", "leaf"} {
		defs = append(defs, &target.Target{
			BusinessLine: "biz",
			ID:           name,
			Version:      "1",
			Decider:      target.DeciderEndpoint{URL: "http://tree.test", GuaranteeTier: decider.TierL0Mediated},
			Delegation:   target.DelegationBounds{MaxDepth: 4},
			Capabilities: []string{"agent:*", "read"},
		})
	}
	targets, err := target.NewRegistry(defs...)
	executionMust(t, err)
	var core *wiring.Kernel
	sessions := map[string]string{}
	mux := v2DecideMux(func(ctx context.Context, r *v2.DecideRequest) (*v2.Proposal, error) {
		st, err := core.Service.Load(ctx, r.SessionId)
		if err != nil {
			return nil, err
		}
		name := st.Target.GetTargetId()
		mu.Lock()
		sessions[name] = r.SessionId
		mu.Unlock()
		p := &v2.Proposal{ProposalId: fmt.Sprintf("p-%s-%d", name, r.StateRev), ExecId: r.ExecId, ExecEpoch: r.ExecEpoch, ExpectedStateRev: r.StateRev, ConsumedSeq: r.FactsThrough, Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS, Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}}
		if r.StateRev != 0 {
			p.Control.Kind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
			return p, nil
		}
		versions := map[string]string{}
		for _, cp := range r.Capabilities {
			versions[cp.CapabilityId] = cp.CapabilityVersion
		}
		child := func(tgt string) *v2.EffectIntent {
			return makeBoundIntent(t, tgt, v2.EffectKind_EFFECT_KIND_CHILD_EXECUTION, "agent__"+tgt, versions["agent__"+tgt], tgt, "task", map[string]string{"agent": tgt, "task": "task"})
		}
		switch name {
		case "parent":
			p.Intents = []*v2.EffectIntent{child("left"), child("right")}
		case "left":
			p.Intents = []*v2.EffectIntent{child("leaf")}
		default:
			// 右子任务与左侧孙任务同时发起提案，不能让先到者提前独占额度。
			switch arrivals.Add(1) {
			case 1:
				close(first)
			case 2:
				close(ready)
			}
			select {
			case <-ready:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			p.Intents = []*v2.EffectIntent{makeBoundIntent(t, "call", v2.EffectKind_EFFECT_KIND_CAPABILITY, "read", versions["read"], "receiver", "item", map[string]string{"item": "a"})}
		}
		return p, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Result(), nil
	})}
	var calls atomic.Int32
	receiver := capability.Func{S: capability.Spec{Name: "read", ReadOnly: true, Risk: v2.Risk_RISK_LOW}, Fn: func(context.Context, capability.Invocation) ([]*v2.ContentBlock, error) {
		calls.Add(1)
		return model.TextBlocks("ok"), nil
	}}
	locator := splitLocator(t)
	parts := map[int]wiring.Stores{0: wiring.MemoryShard(clk, locator), 1: wiring.MemoryShard(clk, locator)}
	if backend == "postgres" {
		for id := range 2 {
			pool, n := pgtest.FreshDatabase(t)
			parts[id] = pgwiring.PostgresShard(pool, n, clk, locator, id)
		}
	}
	stores, err := wiring.Sharded(ctx, locator, parts, wiring.ShardOptions{DeterministicQueues: true})
	executionMust(t, err)
	core = wiring.New(stores, wiring.Options{
		Clock: clk, IDs: ids.Sequential, Targets: targets, HTTPClient: hc, Blobs: artifact.NewMemBlobs(),
		Local:  []capability.Capability{receiver},
		Limits: wiring.LimitOptions{ManagedCallLimits: map[string]int64{"biz": 1}},
		Security: wiring.SecurityOptions{AcceptRelay: func(_ context.Context, bl, dest string) (bool, error) {
			return bl == "biz" && (strings.HasPrefix(dest, "biz/") || dest == "receiver" || dest == "leaf" || dest == "left" || dest == "right"), nil
		}},
	})

	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "parent"})
	executionMust(t, err)
	sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("go"))
	executionMust(t, err)
	var wg sync.WaitGroup
	run := func(id string) {
		worker := runtime.New(core.WorkerConfig(id, workqueue.Pool{}, nil))
		for range 70 {
			did, err := worker.Step(ctx)
			if err != nil {
				t.Errorf("worker %s: %v", id, err)
				cancel()
				return
			}
			if !did {
				return
			}
		}
	}
	wg.Go(func() { run("one") })
	select {
	case <-first:
		wg.Go(func() { run("two") })
	case <-ctx.Done():
	}
	wg.Wait()
	if len(sessions) != 4 || calls.Load() != 1 || arrivals.Load() != 2 {
		t.Fatalf("sessions=%v deliveries=%d contenders=%d", sessions, calls.Load(), arrivals.Load())
	}
	accepted, denied := 0, 0
	locations := map[int]bool{}
	for name, id := range sessions {
		loc, err := locator.Locate(shard.Target{Kind: shard.SessionData, Key: id})
		executionMust(t, err)
		locations[loc] = true
		st, err := core.Service.Load(ctx, id)
		executionMust(t, err)
		if st.Executions.Len() != 1 {
			t.Fatalf("missing execution for %s", name)
		}
		for _, ex := range st.Executions.All {
			if name == "leaf" || name == "right" {
				if len(ex.EffectIDs) == 1 && st.EffectStates.Get(ex.EffectIDs[0]).OutcomeKnowledge == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
					accepted++
				}
				if len(ex.EffectIDs) == 0 && ex.FailureCode == "budget_exceeded" {
					denied++
				}
			}
			if ex.CallBudget.GetVersion() != 1 || ex.CallBudget.GetLimit() != 1 || ex.RootExecID != sub.ExecID || name != "parent" && ex.ExecID == sub.ExecID {
				t.Fatalf("wrong root for %s", name)
			}
		}
	}
	if accepted != 1 || denied != 1 {
		t.Fatalf("accepted=%d denied=%d", accepted, denied)
	}
	if len(locations) != 2 {
		t.Fatalf("expected both shards: %v", sessions)
	}
	owner, err := locator.Locate(shard.Target{Kind: shard.EndUser, Key: "user"})
	executionMust(t, err)
	b, err := parts[owner].Budgets.GetBudget(ctx, "biz", "user", sub.ExecID)
	executionMust(t, err)
	if b.Consumed["calls"] != 1 || b.Reserved["calls"] != 0 || b.RootSessionID != sid {
		t.Fatal("missing tree reservation")
	}
}
