package app_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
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
			agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "assistant", Version: "1", Model: "echo/any", Capabilities: []string{"read"}, Context: agentdef.Context{Scope: agentdef.ScopeRun}})
			executionMust(t, err)
			turns, calls := 0, 0
			opts := app.Options{Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), UnifiedRead: app.EntryARollout{"biz": 100}, ManagedCallLimits: map[string]int64{"biz": 1},
				Model: parityProvider(func(*model.Request) *model.Response {
					turns++
					if turns <= 2 {
						return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "read", ArgumentsJson: "{}"}}}
					}
					return &model.Response{Content: model.TextBlocks("done")}
				}),
				Local: []capability.Capability{capability.Func{S: capability.Spec{Name: "read", ReadOnly: true, Risk: v1.Risk_RISK_LOW, InputSchema: []byte(`{"type":"object"}`)}, Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
					calls++
					return nil, errors.New("business failure")
				}}}}
			if mode == "initially-unlimited" {
				opts.ManagedCallLimits = nil
			}
			if mode == "zero" {
				opts.ManagedCallLimits["biz"] = 0
			}
			stores := app.Memory(clk)
			if mode == "postgres-settlement-lost" {
				pool, n := pgtest.FreshDatabase(t)
				stores = app.Postgres(pool, n, clk)
			}
			starts := &budgetStarts{BudgetStore: stores.Budgets}
			stores.Budgets = starts
			if mode == "initially-unlimited" {
				stores.Budgets = nil
			}
			core := app.NewCore(stores, opts)
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "assistant"})
			executionMust(t, err)
			sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("first"))
			executionMust(t, err)
			worker := runtime.New(core.WorkerConfig("first", workqueue.Pool{}, nil))
			runWorkerSteps(t, worker, 10, func() bool {
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				return st.Executions[sub.RunID] != nil
			})
			if mode == "removed" {
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				cfg := core.WorkerConfig("offline", workqueue.Pool{}, nil)
				core.Service.Budgets = nil
				if _, err := core.Service.BuildDecideRequest(ctx, st, sub.RunID); !errors.Is(err, service.ErrExecutionConfiguration) {
					t.Fatalf("direct decision bypassed limit: %v", err)
				}
				if _, err := cfg.ExecutionService.BuildDecideRequest(ctx, st, sub.RunID); !errors.Is(err, service.ErrExecutionConfiguration) {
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
				b, err := stores.Budgets.GetBudget(ctx, "biz", "user", sub.RunID)
				executionMust(t, err)
				if b.Reserved["calls"] != 1 || b.Consumed["calls"] != 0 {
					t.Fatalf("lost settlement: %+v", b)
				}
				opts.ManagedCallLimits = nil
			}
			switch mode {
			case "raised":
				opts.ManagedCallLimits["biz"] = 9
			case "removed":
				opts.ManagedCallLimits = nil
			case "initially-unlimited":
				opts.ManagedCallLimits = map[string]int64{"biz": 0}
			}
			clk.Advance(time.Minute)
			core = app.NewCore(stores, opts)
			worker = runtime.New(core.WorkerConfig("replacement", workqueue.Pool{}, nil))
			runWorkerSteps(t, worker, 24, func() bool {
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				return st.Run(sub.RunID).Status.Terminal()
			})
			st, err := core.Service.Load(ctx, sid)
			executionMust(t, err)

			ex := st.Executions[sub.RunID]
			if ex.CallBudget.GetVersion() != 1 || ex.ExecEpoch < 2 {
				t.Fatalf("missing budget or takeover: %+v", ex)
			}
			if mode == "initially-unlimited" {
				if calls != 2 || ex.Status != session.ExecutionDone || ex.CallBudget.Limit != nil {
					t.Fatalf("calls=%d status=%s", calls, ex.Status)
				}
				return
			}
			b, err := stores.Budgets.GetBudget(ctx, "biz", "user", sub.RunID)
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

func TestLegacyUnbudgetedDecision(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "assistant", Version: "1", Model: "echo/any"})
	executionMust(t, err)
	stores := app.Memory(clk)
	core := app.NewCore(stores, app.Options{Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), UnifiedText: app.EntryARollout{"biz": 100}})
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "assistant"})
	executionMust(t, err)
	sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("text"))
	executionMust(t, err)
	st, err := core.Service.Load(ctx, sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.RunID, RunId: sub.RunID, ExecEpoch: 1, BizVersion: "1", StartSeq: st.Seq}}}))
	cfg := core.WorkerConfig("legacy", workqueue.Pool{}, nil)
	for _, b := range []usage.BudgetStore{stores.Budgets, nil} {
		core.Service.Budgets = b
		_, err := cfg.ExecutionService.BuildDecideRequest(ctx, st, sub.RunID)
		executionMust(t, err)
	}
}

func TestLegacyManualCallCharge(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	stores := app.Memory(clk)
	gen := ids.Sequential("manual")
	sid, err := gen.Session("user")
	executionMust(t, err)
	core, p, _ := newExecutionCore(t, stores, clk, gen)
	executionMust(t, core.Store.Commit(ctx, &session.State{SessionID: sid},
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user"}}},
		&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: p.ExecId}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: p.ExecId, RunId: p.ExecId, BizVersion: "1", ExecEpoch: 1}}}))
	p.ConsumedSeq = 3
	resolve := core.Service.ResolveEffect
	core.Service.ResolveEffect = func(ctx context.Context, st *session.State, in *v1.EffectIntent) (service.EffectPolicy, error) {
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
