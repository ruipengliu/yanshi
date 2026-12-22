package sim

import (
	"context"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/model"
	"yanshi/internal/revocation"
	"yanshi/internal/runtime"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

type sourceBindingModel struct{ called bool }

func (m *sourceBindingModel) Generate(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
	if m.called {
		return &model.Response{Content: model.TextBlocks("处理完成")}, nil
	}
	m.called = true
	return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "memory_save",
		ArgumentsJson: `{"category":"preference","content":"用户爱喝无糖茶"}`}}}, nil
}

type sourceBindingFault struct {
	runtime.ExecutionDecider
	mode     string
	oldSeq   uint64
	injected int
}

func (f *sourceBindingFault) DecideExecution(ctx context.Context, step decisionstep.Step, plan decisionstep.Plan, onDelta func(model.Delta)) (*decisionstep.Result, error) {
	result, err := f.ExecutionDecider.DecideExecution(ctx, step, plan, onDelta)
	if err != nil {
		return result, err
	}
	for _, call := range result.Response.ToolCalls {
		b := call.GetSourceBinding()
		if b == nil {
			continue
		}
		switch f.mode {
		case "forged":
			b.SourceSha256 = "forged"
		case "cross-run":
			b.EventSeq = f.oldSeq
		case "replaced-params":
			call.SourceBoundArgumentsJson = `{"category":"preference","content":"另一段文字"}`
		default:
			continue
		}
		f.injected++
	}
	return result, nil
}

func TestSourceBindingFaultSimulation(t *testing.T) {
	t.Parallel()
	const wholeText = "另外记一下，我爱喝无糖茶。"
	var total Stats
	for _, mode := range []string{"forged", "cross-run", "replaced-params", "takeover", "withdrawn"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			stores := app.Memory(clk)
			registry, err := agentdef.NewRegistry(&agentdef.Def{Name: "binding", Version: "1", Model: "sim/m",
				Capabilities: []string{"memory_save"}})
			if err != nil {
				t.Fatal(err)
			}
			core := app.NewCore(stores, app.Options{Clock: clk, Agents: registry, Model: &sourceBindingModel{}})
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "binding"})
			if err != nil {
				t.Fatal(err)
			}
			st, err := core.Store.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			old := &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "old", Input: model.TextBlocks(wholeText)}}}
			err = core.Store.Commit(ctx, st, old,
				&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "old", Attempt: 1}}},
				&v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: "old", Attempt: 1,
					ToolCalls: []*v1.ToolCall{{CallId: "file", Capability: "phone__read_file", ArgumentsJson: "{}"}}}}},
				&v1.Event{Payload: &v1.Event_ToolCallStarted{ToolCallStarted: &v1.ToolCallStarted{RunId: "old", Attempt: 1, CallId: "file", NodeId: "phone"}}},
				session.ExternalResult("old", "file", model.TextBlocks("文件"), false),
				&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: "old", Attempt: 1}}},
			)
			if err != nil {
				t.Fatal(err)
			}
			run, err := core.Service.SubmitWithID(ctx, sid, "input", model.TextBlocks(wholeText))
			if err != nil {
				t.Fatal(err)
			}
			cfg := core.WorkerConfig("first", workqueue.Pool{}, nil)
			cfg.Heartbeat = 0
			fault := &sourceBindingFault{ExecutionDecider: cfg.ExecutionDecider, mode: mode, oldSeq: old.GetSeq()}
			cfg.ExecutionDecider = fault
			worker := runtime.New(cfg)
			var approval, changed, finished bool
			var startedAttempts int
			for range 40 {
				if _, err := worker.Step(ctx); err != nil {
					t.Fatal(err)
				}
				st, err = core.Store.Load(ctx, sid)
				if err != nil {
					t.Fatal(err)
				}
				r := st.Run(run.RunID)
				if r == nil || len(r.Calls) == 0 {
					continue
				}
				c := r.Calls[0]
				approval, startedAttempts = c.Approval != nil, len(c.StartedAttempts)
				if approval {
					break
				}
				if c.Done {
					finished = true
					break
				}
				if c.Started() && !changed {
					changed = true
					if mode == "takeover" {
						if err := worker.Stop(ctx); err != nil {
							t.Fatal(err)
						}
						cfg.ID = "second"
						worker = runtime.New(cfg)
					}
					if mode == "withdrawn" {
						_, err := stores.Revocations.Revoke(ctx, revocation.Record{
							Key:           revocation.Key{BusinessLine: "biz", EndUser: "user", Kind: "input", ID: "input"},
							MinValidEpoch: 1, RevokedAt: clk.Now(), UpdatedAt: clk.Now(), SessionID: sid,
						})
						if err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			events, err := eventlog.ReadAll(ctx, stores.Log, sid, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := checkMemorySourceBindings(events); err != nil {
				t.Fatal(err)
			}
			hits, err := core.Memory.List(ctx, "biz", "user", "", "", false, 10)
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "takeover":
				if approval || startedAttempts != 2 || !finished || len(hits) != 1 || hits[0].Content != wholeText {
					t.Fatalf("takeover: approval=%t attempts=%d finished=%t writes=%d", approval, startedAttempts, finished, len(hits))
				}
				total.SourceBindingTakeovers++
			case "withdrawn":
				if !changed || approval || !finished || len(hits) != 0 {
					t.Fatalf("withdrawal: injected=%t approval=%t finished=%t writes=%d", changed, approval, finished, len(hits))
				}
				total.SourceBindingWithdrawals++
			default:
				if fault.injected != 1 || !approval || startedAttempts != 0 || len(hits) != 0 {
					t.Fatalf("fault not contained: injected=%d approval=%t attempts=%d writes=%d", fault.injected, approval, startedAttempts, len(hits))
				}
				switch mode {
				case "forged":
					total.SourceBindingForgeries++
				case "cross-run":
					total.SourceBindingCrossRuns++
				case "replaced-params":
					total.SourceBindingParamChanges++
				}
			}
		})
	}
	t.Logf("source bindings: forgeries=%d cross-run=%d parameter changes=%d takeovers=%d withdrawals=%d",
		total.SourceBindingForgeries, total.SourceBindingCrossRuns, total.SourceBindingParamChanges, total.SourceBindingTakeovers, total.SourceBindingWithdrawals)
	if total.SourceBindingForgeries+total.SourceBindingCrossRuns+total.SourceBindingParamChanges+total.SourceBindingTakeovers+total.SourceBindingWithdrawals != 5 {
		t.Fatal("incomplete source binding fault coverage")
	}
}
