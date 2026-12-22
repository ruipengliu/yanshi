package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/extloop"
	"yanshi/internal/ids"
	"yanshi/internal/live"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/runtime"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

type parityProvider func(*model.Request) *model.Response

func (p parityProvider) Generate(_ context.Context, r *model.Request, delta func(model.Delta)) (*model.Response, error) {
	out := p(r)
	if delta != nil {
		delta(model.Delta{Text: model.Text(out.Content)})
	}
	return out, nil
}

type draftProbe struct {
	live.Discard
	chunks int
}

func (p *draftProbe) Publish(d live.Delta) {
	if d.Text != "" && !d.End {
		p.chunks++
	}
}

var errStopWorker = errors.New("simulated worker exit")

type crashDecision struct {
	runtime.ExecutionService
	at string
}

func (c crashDecision) SubmitProposal(ctx context.Context, sid string, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
	if c.at == "before" {
		return nil, errStopWorker
	}
	resp, err := c.ExecutionService.SubmitProposal(ctx, sid, p)
	if err == nil && c.at == "lost" {
		return nil, errStopWorker
	}
	return resp, err
}
func TestUnifiedHistory(t *testing.T) {
	got := observeEntry(t, "history", "unified")
	if !reflect.DeepEqual(got, observation{[]string{"reply", "reply"}, session.RunCompleted}) {
		t.Fatal("unexpected history", got)
	}
}

func TestReadOnlyEntry(t *testing.T) {
	for _, name := range []string{"tool", "mixed", "undeclared", "receipt-takeover", "tool-interrupt", "lost-receipt", "retry-check", "retry-timeout"} {
		t.Run(name, func(t *testing.T) {
			got := observeEntry(t, name, "read")
			want := observation{[]string{"invoke", "receipt", "reply"}, session.RunCompleted}
			if name == "lost-receipt" {
				want.trace = []string{"invoke", "unknown", "reply"}
			}
			if name == "retry-check" || name == "retry-timeout" {
				want.trace = []string{"invoke", "denied", "invoke", "receipt", "reply"}
			}
			if name == "tool-interrupt" {
				want = observation{[]string{"invoke"}, session.RunInterrupted}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("trace=%v status=%v", got.trace, got.status)
			}
		})
	}
}

func TestUnifiedOutputRecovery(t *testing.T) {
	for _, at := range []string{"before", "lost", "delivered"} {
		t.Run(at, func(t *testing.T) {
			got := observeEntry(t, at, "unified")
			if !reflect.DeepEqual(got, observation{[]string{"reply"}, session.RunCompleted}) {
				t.Fatal("unexpected recovery trace", got)
			}
		})
	}
}

type observation struct {
	trace  []string
	status session.RunStatus
}

func TestEntryParity(t *testing.T) {
	for _, name := range []string{"text", "tool", "block", "interject", "interrupt", "takeover"} {
		t.Run(name, func(t *testing.T) {
			for _, lane := range []string{"standard", "v2", "unified"} {
				t.Run(lane, func(t *testing.T) {
					want := observation{[]string{"reply"}, session.RunCompleted}
					switch name {
					case "interrupt":
						want = observation{nil, session.RunInterrupted}
					case "interject":
						// 标准循环允许已经开始的推理提交，v2 以消费水位为屏障。
						if lane == "standard" {
							want.trace = []string{"stale"}
						}
					case "tool":
						want.trace = []string{"invoke", "receipt", "reply"}
					case "block":
						// 标准循环展示固定拒答，远端 v2 丢弃被拦截的输出并结束为失败。
						want.trace = []string{"refusal"}
						if lane != "standard" {
							want = observation{nil, session.RunFailed}
						}
					}
					if got := observeEntry(t, name, lane); !reflect.DeepEqual(got, want) {
						t.Fatalf("trace=%v status=%v, want %v %v", got.trace, got.status, want.trace, want.status)
					}
				})
			}
		})
	}
}
func observeEntry(t *testing.T, name, lane string) observation {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	def := &agentdef.Def{Name: "assistant", Version: "1", Model: "echo/any", Context: agentdef.Context{Scope: agentdef.ScopeRun}}
	if name == "history" {
		def.Context.Scope = ""
	}
	if lane == "v2" {
		def.Loop = &agentdef.LoopRef{Server: "main", Models: []string{def.Model}}
		def.Model = ""
	}
	var got observation
	record := func(s string) { got.trace = append(got.trace, s) }
	tool := name == "tool" || lane == "read"
	if tool {
		def.Capabilities = []string{"read"}
	}
	if name == "mixed" {
		def.Capabilities = append(def.Capabilities, "write")
	}
	agents, err := agentdef.NewRegistry(def)
	executionMust(t, err)
	var inject func()
	count := 0
	provider := parityProvider(func(req *model.Request) *model.Response {
		count++
		if name == "history" && count == 2 && (len(req.Messages) != 3 || req.Messages[1].Role != model.RoleAssistant || model.Text(req.Messages[1].Content) != "answer") {
			record("lost-history")
		}
		if count == 1 && inject != nil {
			inject()
		}
		if tool {
			if count == 1 {
				return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "read", ArgumentsJson: `{"n":1}`}}}
			}
			for i, m := range req.Messages {
				if m.Role == model.RoleTool && strings.Contains(model.Text(m.Content), "OUTCOME_KNOWLEDGE_UNKNOWN") {
					record("unknown")
				}
				if m.Role == model.RoleTool && (model.Text(m.Content) == "ok" && lane != "v2" || lane == "v2" && strings.Contains(model.Text(m.Content), "OUTCOME_KNOWLEDGE_SUCCEEDED")) && i > 0 && len(req.Messages[i-1].ToolCalls) == 1 && req.Messages[i-1].ToolCalls[0].CallId == m.ToolCallID && m.ToolCallID != "" {
					record("receipt")
				}
			}
		}
		text := "answer"
		if name == "interject" && model.Text(req.Messages[len(req.Messages)-1].Content) != "second" {
			text = "stale"
		}
		return &model.Response{Content: model.TextBlocks(text)}
	})
	loop := stdloop.Loop{Model: provider, Resolve: func(_ context.Context, r *v1.DecideRequest) (decisionstep.Step, error) {
		return decisionstep.Step{Request: r, RunID: r.ExecId, Context: def.View().Context}, nil
	}}
	mux := v2DecideMux(loop.HandleDecide)
	hc := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Result(), nil
	})}
	loops := extloop.NewRegistry([]extloop.Server{{Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://parity.test"}}, hc)
	var deliveredID string
	checkRetry := name == "retry-check" || name == "retry-timeout"
	var denyRetry bool
	receiver := capability.Func{S: capability.Spec{Name: "read", ReadOnly: name != "undeclared", Risk: v1.Risk_RISK_LOW, InputSchema: []byte(`{"type":"object"}`)}, Fn: func(_ context.Context, in capability.Invocation) ([]*v1.ContentBlock, error) {
		if in.Arguments != `{"n":1}` {
			record("bad-args")
		}
		record("invoke")
		if name == "lost-receipt" || checkRetry && deliveredID == "" {
			deliveredID = in.CallID
			return nil, context.DeadlineExceeded
		}
		return model.TextBlocks("ok"), nil
	}}
	if checkRetry {
		receiver.S.Idempotent = true
		receiver.Pre = func(_ context.Context, in capability.Invocation) error {
			if deliveredID != "" && (in.Arguments != `{"n":1}` || in.CallID != deliveredID) {
				record("bad-retry")
			}
			if denyRetry {
				record("denied")
				if name == "retry-timeout" {
					return context.DeadlineExceeded
				}
				return errors.New("denied")
			}
			return nil
		}
	}
	stores := app.Memory(clk)
	opts := app.Options{Clock: clk, IDs: ids.Sequential, Agents: agents, Model: provider, Loops: loops, Blobs: artifact.NewMemBlobs(), Local: []capability.Capability{receiver}, ExecutionTarget: func(context.Context, *session.State, string) (string, string, error) { return "receiver", "item", nil }, Moderator: funcModerator(func(_ context.Context, r moderation.Request) (moderation.Verdict, error) {
		return moderation.Verdict{Block: name == "block" && r.Stage == moderation.Output}, nil
	})}
	if lane == "unified" {
		opts.UnifiedText = app.EntryARollout{"biz": 100}
	}
	if lane == "read" {
		opts.UnifiedRead = app.EntryARollout{"biz": 100}
		opts.ManagedCallLimits = map[string]int64{"biz": 1}
		opts.ExecutionTarget = nil
		opts.Local = append(opts.Local, capability.Func{S: capability.Spec{Name: "write", Risk: v1.Risk_RISK_LOW}})
	}
	probe := new(draftProbe)
	opts.Live = probe
	core := app.NewCore(stores, opts)
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "assistant"})
	executionMust(t, err)
	if lane == "unified" || lane == "read" {
		opts.UnifiedRead = nil
		// 创建后立即撤回灰度，已创建的会话仍须走同一条路径。
		opts.UnifiedText = nil
		core = app.NewCore(stores, opts)
	}
	sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("first"))
	executionMust(t, err)
	inject = func() {
		switch name {
		case "interject":
			_, err = core.Service.Submit(ctx, sid, model.TextBlocks("second"))
		case "interrupt":
			err = core.Service.Interrupt(ctx, sid, sub.RunID)
		}
		if err != nil {
			record("inject-error")
		}
	}
	cfg := core.WorkerConfig("worker", workqueue.Pool{}, nil)
	if name == "before" || name == "lost" {
		cfg.ExecutionService = crashDecision{cfg.ExecutionService, name}
	}
	worker := runtime.New(cfg)
	restarted := false
	for i := range 25 {
		did, err := worker.Step(ctx)
		if !restarted && deliveredID != "" {
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected timeout, got %v", err)
			}
			key := effect.Key{SessionID: sid, EffectID: deliveredID}
			row, err := stores.Effects.Get(ctx, key)
			executionMust(t, err)
			clk.Advance(row.NextReconcileAt.Sub(clk.Now()) + time.Minute)
			if checkRetry {
				denyRetry = true
				if err := core.Reconciler(nil).Step(ctx, 1); err == nil || errors.Is(err, effect.ErrInvalid) || name == "retry-timeout" && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("检查超时没有保留暂时故障 %v", err)
				}
				row, err = stores.Effects.Get(ctx, key)
				executionMust(t, err)
				if row.OutcomeKnowledge != effect.Pending || row.DeliveryNo != 1 || len(got.trace) != 2 || got.trace[1] != "denied" {
					t.Fatalf("拒绝后 delivery=%d trace=%v", row.DeliveryNo, got.trace)
				}
				denyRetry = false
				clk.Advance(time.Minute)
			}
			executionMust(t, core.Reconciler(nil).Step(ctx, 1))
			row, err = stores.Effects.Get(ctx, key)
			executionMust(t, err)
			if checkRetry {
				if row.DeliveryNo != 2 || row.OutcomeKnowledge != effect.Succeeded {
					t.Fatalf("重投 delivery=%d outcome=%s", row.DeliveryNo, row.OutcomeKnowledge)
				}
			} else if row.DeliveryNo != 1 || row.OutcomeKnowledge != effect.Unknown {
				t.Fatalf("delivery=%d outcome=%s", row.DeliveryNo, row.OutcomeKnowledge)
			}
			restarted = true
			worker = runtime.New(core.WorkerConfig("replacement", workqueue.Pool{}, nil))
			continue
		}
		if !restarted && (name == "receipt-takeover" || name == "tool-interrupt") && len(got.trace) == 1 {
			executionMust(t, err)
			restarted = true
			if name == "tool-interrupt" {
				executionMust(t, core.Service.Interrupt(ctx, sid, sub.RunID))
			}
			clk.Advance(time.Minute)
			worker = runtime.New(core.WorkerConfig("replacement", workqueue.Pool{}, nil))
			continue
		}
		if !restarted && (errors.Is(err, errStopWorker) || name == "lost" && count == 1 || name == "delivered" && count == 1) {
			restarted = true
			clk.Advance(time.Minute)
			worker = runtime.New(core.WorkerConfig("replacement", workqueue.Pool{}, nil))
			if err == nil || errors.Is(err, errStopWorker) {
				continue
			}
		}
		// 中断可能先于远端提交完成，仍须检查最终状态与零交付。
		if name == "interrupt" && errors.Is(err, service.ErrConflict) {
			break
		}
		executionMust(t, err)
		if (i == 0 && lane != "unified" || i == 2 && lane == "unified") && name == "takeover" {
			clk.Advance(time.Minute)
			worker = runtime.New(core.WorkerConfig("other", workqueue.Pool{}, nil))
		}
		if !did && name == "history" && count == 1 {
			_, err = core.Service.Submit(ctx, sid, model.TextBlocks("next"))
			executionMust(t, err)
			continue
		}
		if !did {
			break
		}
	}
	st, err := core.Service.Load(ctx, sid)
	executionMust(t, err)
	got.status = st.Run(sub.RunID).Status
	if lane == "read" && (st.Executions[sub.RunID] != nil) != (name != "mixed" && name != "undeclared") {
		t.Fatal("unexpected read path")
	}
	if lane == "read" && st.Executions[sub.RunID] != nil {
		b, err := stores.Budgets.GetBudget(ctx, "biz", "user", sub.RunID)
		executionMust(t, err)
		held := int64(0)
		if name == "lost-receipt" {
			held = 1
		}
		if b.Reserved["calls"] != held || b.Consumed["calls"] != 1-held {
			t.Fatalf("reserved=%d consumed=%d", b.Reserved["calls"], b.Consumed["calls"])
		}
	}
	if lane == "unified" && (st.Executions[sub.RunID] != nil) != (name != "tool") {
		t.Fatal("unexpected execution path")
	}
	if name == "text" && lane == "unified" && probe.chunks != 1 {
		t.Fatal("missing draft")
	}
	if name == "before" && count != 2 {
		t.Fatal("missing inference after uncommitted proposal")
	}
	if (name == "takeover" || name == "lost" || name == "delivered") && count != 1 {
		t.Fatal("unexpected repeated inference")
	}
	events, err := stores.Log.Read(ctx, sid, 0, 100)
	executionMust(t, err)
	for _, e := range events {
		var text string
		if a := e.GetAssistantMessage(); a != nil && len(a.ToolCalls) == 0 {
			text = model.Text(a.Content)
		} else if d := e.GetOutputDelivered(); d != nil {
			var out struct{ Text string }
			executionMust(t, json.Unmarshal(d.ParamsJson, &out))
			text = out.Text
		} else {
			continue
		}
		switch text {
		case "stale":
			record("stale")
		case "answer":
			record("reply")
		case moderation.Refusal:
			record("refusal")
		default:
			record("unexpected")
		}
	}
	return got
}
