package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

type budgetStarts struct {
	usage.BudgetStore
	count int
}

func (b *budgetStarts) InitBudget(ctx context.Context, bl, eu, root, sid string, limits map[string]int64, at time.Time) error {
	b.count++
	return b.BudgetStore.InitBudget(ctx, bl, eu, root, sid, limits, at)
}

type settlementOutage struct{ usage.BudgetStore }

var errSettlement = errors.New("settlement unavailable")

func (settlementOutage) Settle(context.Context, usage.BudgetReservationKey, int64, time.Time) (usage.BudgetReservation, error) {
	return usage.BudgetReservation{}, errSettlement
}

func TestManagedCallTakeover(t *testing.T) {
	for _, mode := range []string{"unchanged", "raised", "removed", "initially-unlimited", "settlement-lost", "postgres-settlement-lost", "zero"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			targets, err := target.NewRegistry(&target.Target{
				BusinessLine: "biz", ID: "assistant", Version: "1",
				Decider:      target.DeciderEndpoint{URL: "http://budget.test", GuaranteeTier: decider.TierL0Mediated},
				Capabilities: []string{"read"},
			})
			executionMust(t, err)
			turns, calls := 0, 0
			mux := v2DecideMux(func(_ context.Context, r *v2.DecideRequest) (*v2.Proposal, error) {
				turns++
				p := &v2.Proposal{
					ProposalId: fmt.Sprintf("p-%d-%d", r.ExecEpoch, r.StateRev),
					ExecId:     r.ExecId, ExecEpoch: r.ExecEpoch, ExpectedStateRev: r.StateRev, ConsumedSeq: r.FactsThrough,
					Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
					Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
				}
				if turns <= 2 {
					var ver string
					for _, cp := range r.Capabilities {
						if cp.CapabilityId == "read" {
							ver = cp.CapabilityVersion
						}
					}
					p.Intents = []*v2.EffectIntent{makeBoundIntent(t, fmt.Sprintf("read-%d", turns), v2.EffectKind_EFFECT_KIND_CAPABILITY, "read", ver, "local", "item", map[string]string{})}
					return p, nil
				}
				p.Control.Kind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
				return p, nil
			})
			hc := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, r)
				return w.Result(), nil
			})}
			opts := wiring.Options{
				Clock: clk, IDs: ids.Sequential, Targets: targets, HTTPClient: hc, Blobs: artifact.NewMemBlobs(),
				Limits:   wiring.LimitOptions{ManagedCallLimits: map[string]int64{"biz": 1}},
				Security: wiring.SecurityOptions{AcceptRelay: func(_ context.Context, bl, _ string) (bool, error) { return bl == "biz", nil }},
				Local: []capability.Capability{capability.Func{S: capability.Spec{Name: "read", ReadOnly: true, Risk: v2.Risk_RISK_LOW, InputSchema: []byte(`{"type":"object"}`)}, Fn: func(context.Context, capability.Invocation) ([]*v2.ContentBlock, error) {
					calls++
					return nil, errors.New("business failure")
				}}},
			}
			if mode == "initially-unlimited" {
				opts.Limits.ManagedCallLimits = nil
			}
			if mode == "zero" {
				opts.Limits.ManagedCallLimits["biz"] = 0
			}
			stores := wiring.Memory(clk)
			if mode == "postgres-settlement-lost" {
				pool, n := pgtest.FreshDatabase(t)
				stores = pgwiring.Postgres(pool, n, clk)
			}
			starts := &budgetStarts{BudgetStore: stores.Budgets}
			stores.Budgets = starts
			if mode == "initially-unlimited" {
				stores.Budgets = nil
			}
			core := wiring.New(stores, opts)
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "assistant"})
			executionMust(t, err)
			sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("first"))
			executionMust(t, err)
			worker := runtime.New(core.WorkerConfig("first", workqueue.Pool{}, nil))
			runWorkerSteps(t, worker, 10, func() bool {
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				ex := st.Executions.Get(sub.ExecID)
				return ex != nil && ex.ExecEpoch == 1
			})
			if mode == "removed" {
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				cfg := core.WorkerConfig("offline", workqueue.Pool{}, nil)
				core.Service.Budgets = nil
				if _, err := core.Service.BuildDecideRequest(ctx, st, sub.ExecID); !errors.Is(err, service.ErrExecutionConfiguration) {
					t.Fatalf("direct decision bypassed limit: %v", err)
				}
				if _, err := cfg.ExecutionService.BuildDecideRequest(ctx, st, sub.ExecID, func(*v2.DecideRequest) error {
					t.Fatal("disclosure requested without budget configuration")
					return nil
				}); !errors.Is(err, service.ErrExecutionConfiguration) {
					t.Fatalf("missing budget service allowed: %v", err)
				}
				core.Service.Budgets = stores.Budgets
			}
			if mode == "settlement-lost" || mode == "postgres-settlement-lost" {
				core.Service.Budgets = settlementOutage{stores.Budgets}
				for range 8 {
					_, err = worker.Step(ctx)
					if err != nil {
						break
					}
				}
				if !errors.Is(err, errSettlement) || calls != 1 {
					t.Fatalf("settlement fault missing: calls=%d err=%v", calls, err)
				}
				b, err := stores.Budgets.GetBudget(ctx, "biz", "user", sub.ExecID)
				executionMust(t, err)
				if b.Reserved["calls"] != 1 || b.Consumed["calls"] != 0 {
					t.Fatalf("lost settlement: %+v", b)
				}
				opts.Limits.ManagedCallLimits = nil
			}
			switch mode {
			case "raised":
				opts.Limits.ManagedCallLimits["biz"] = 9
			case "removed":
				opts.Limits.ManagedCallLimits = nil
			case "initially-unlimited":
				opts.Limits.ManagedCallLimits = map[string]int64{"biz": 0}
				stores.Budgets = starts
			}
			clk.Advance(time.Minute)
			core = wiring.New(stores, opts)
			worker = runtime.New(core.WorkerConfig("replacement", workqueue.Pool{}, nil))
			runWorkerSteps(t, worker, 24, func() bool {
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				ex := st.Executions.Get(sub.ExecID)
				return ex != nil && (ex.Status == session.ExecutionDone || ex.Status == session.ExecutionFailed)
			})
			st, err := core.Service.Load(ctx, sid)
			executionMust(t, err)

			ex := st.Executions.Get(sub.ExecID)
			if ex.CallBudget.GetVersion() != 1 || ex.ExecEpoch < 2 {
				t.Fatalf("missing budget or takeover: %+v", ex)
			}
			if mode == "initially-unlimited" {
				if calls != 2 || ex.Status != session.ExecutionDone || ex.CallBudget.Limit != nil {
					t.Fatalf("calls=%d status=%s", calls, ex.Status)
				}
				return
			}
			b, err := stores.Budgets.GetBudget(ctx, "biz", "user", sub.ExecID)
			executionMust(t, err)
			if starts.count != 1 {
				t.Fatalf("budget initialized %d times", starts.count)
			}
			if mode == "zero" {
				if calls != 0 || turns != 1 || ex.FailureCode != "budget_exceeded" || b.Reserved["calls"] != 0 || b.Consumed["calls"] != 0 {
					t.Fatalf("zero limit allowed dispatch: %+v", b)
				}
				return
			}
			if calls != 1 || turns != 2 || b.Limits["calls"] != 1 || b.Consumed["calls"] != 1 || b.Reserved["calls"] != 0 || ex.FailureCode != "budget_exceeded" {
				t.Fatalf("calls=%d turns=%d budget=%+v failure=%s", calls, turns, b, ex.FailureCode)
			}
		})
	}
}

func TestManualEffectBudgetCharge(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	stores := wiring.Memory(clk)
	gen := ids.Sequential("manual")
	sid, err := gen.Session("user")
	executionMust(t, err)
	core, p, _ := newExecutionCore(t, stores, clk, gen)
	executionMust(t, core.Store.Commit(ctx, &session.State{SessionID: sid},
		&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "biz", EndUser: "user", Target: &v2.TargetRef{TargetId: "companion", Version: "1"}}}},
		&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: p.ExecId, InputId: "in-1", Input: model.TextBlocks("go")}}},
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: p.ExecId, BizVersion: "1", ExecEpoch: 1}}}))
	p.ConsumedSeq = 3
	resolve := core.Service.ResolveEffect
	core.Service.ResolveEffect = func(ctx context.Context, st *session.State, in *v2.EffectIntent) (service.EffectPolicy, error) {
		rules, err := resolve(ctx, st, in)
		rules.BudgetCharges = map[string]int64{"calls": 3}
		return rules, err
	}
	executionMust(t, stores.Budgets.InitBudget(ctx, "biz", "user", p.ExecId, sid, map[string]int64{"calls": 3}, clk.Now()))
	_, err = core.Service.SubmitProposal(ctx, sid, p, nil)
	executionMust(t, err)
	b, err := stores.Budgets.GetBudget(ctx, "biz", "user", p.ExecId)
	executionMust(t, err)
	if b.Reserved["calls"] != 3 {
		t.Fatalf("manual charge changed: %+v", b)
	}
}
