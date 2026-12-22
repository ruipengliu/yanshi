package app_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/feed"
	"yanshi/internal/ids"
	"yanshi/internal/live"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

type entrySink struct {
	events []*v1.Event
	draft  live.Delta
}
type subscribedDraft struct {
	live.Bus
	snapshot func(live.Delta)
}

func (b subscribedDraft) Publish(d live.Delta) {
	b.Bus.Publish(d)
	if d.Text != "" && !d.End {
		b.snapshot(d)
	}
}
func (s *entrySink) Event(e *v1.Event) error {
	s.events = append(s.events, e)
	if e.GetRunCompleted() != nil || e.GetRunFailed() != nil || e.GetRunSuspended() != nil {
		return errStopWorker
	}
	return nil
}
func (s *entrySink) Delta(d live.Delta) error { s.draft = d; return errStopWorker }
func (*entrySink) Ping() error                { return nil }
func (*entrySink) Flush() error               { return nil }

func TestReadEntryRecovery(t *testing.T) {
	for _, scenario := range []string{"mixed", "large", "large-args", "reject", "unavailable", "checker", "revoked", "delivery-block"} {
		for _, unified := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/unified=%t", scenario, unified), func(t *testing.T) {
				ctx := t.Context()
				clk := clock.NewFake(time.Unix(1000, 0))
				stores := app.Memory(clk)
				agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any", Capabilities: []string{"read"}, Context: agentdef.Context{Scope: agentdef.ScopeRun}})
				executionMust(t, err)
				input := "start"
				if scenario == "large" {
					input = strings.Repeat("0123456789", 7200) + "end"
				}
				calls, checks, invoked := 0, 0, 0
				args := `{"n":173}`
				if scenario == "large-args" || scenario == "checker" || scenario == "reject" || scenario == "unavailable" {
					args = `{ "value": "` + strings.Repeat("a", 70<<10) + `-end" }`
				}
				recoverCall := scenario == "mixed" || scenario == "large" || scenario == "large-args"
				const followArgs = `{"n":174}`
				rounds := 1
				if scenario == "large-args" {
					rounds = 2
				}
				nextArgs := func() string {
					if invoked > 0 && rounds == 2 {
						return followArgs
					}
					return args
				}
				reviewed := 0
				provider := parityProvider(func(req *model.Request) *model.Response {
					calls++
					if calls == 1 {
						var content []*v1.ContentBlock
						if scenario == "mixed" || scenario == "delivery-block" {
							content = model.TextBlocks("reading")
						}
						return &model.Response{Content: content, ToolCalls: []*v1.ToolCall{{Capability: "read", ArgumentsJson: args}}}
					}
					if recoverCall {
						m := req.Messages
						if len(m) != 1+2*invoked || len(m) < 3 || model.Text(m[0].Content) != input || (model.Text(m[1].Content) == "reading") != (scenario == "mixed") || len(m[1].ToolCalls) != 1 || m[1].ToolCalls[0].ArgumentsJson != args || m[2].Role != model.RoleTool || m[2].ToolCallID == "" || m[2].ToolCallID != m[1].ToolCalls[0].CallId || model.Text(m[2].Content) != "result" {
							t.Errorf("恢复后消息不配对，消息数 %d", len(m))
						}
						if rounds == 2 && calls == 2 {
							return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "read", ArgumentsJson: followArgs}}}
						}
						if rounds == 2 && (len(m) != 5 || len(m[3].ToolCalls) != 1 || m[3].ToolCalls[0].ArgumentsJson != followArgs || m[3].ToolCalls[0].CallId == m[2].ToolCallID || m[4].Role != model.RoleTool || m[4].ToolCallID == "" || m[4].ToolCallID != m[3].ToolCalls[0].CallId || model.Text(m[4].Content) != "result") {
							t.Error("历史快照与本轮回执未独立配对")
						}
					}
					return &model.Response{Content: model.TextBlocks("done")}
				})
				tool := capability.Func{S: capability.Spec{Name: "read", Risk: v1.Risk_RISK_LOW, ReadOnly: true, InputSchema: []byte(`{"type":"object"}`)}, Pre: func(_ context.Context, i capability.Invocation) error {
					checks++
					if i.Arguments != nextArgs() || i.RunID == "" || i.State == nil || i.Agent == nil || i.EndUser != "u" {
						t.Error("检查上下文不完整")
					}
					if scenario == "checker" || scenario == "revoked" && checks > 1 {
						return errors.New("denied")
					}
					return nil
				}, Fn: func(_ context.Context, i capability.Invocation) ([]*v1.ContentBlock, error) {
					if i.Arguments != nextArgs() {
						t.Error("参数被改写")
					}
					invoked++
					return model.TextBlocks("result"), nil
				}}
				opts := app.Options{Agents: agents, Model: provider, Clock: clk, IDs: ids.Sequential, Blobs: artifact.NewMemBlobs(), Local: []capability.Capability{tool}, Moderator: funcModerator(func(_ context.Context, r moderation.Request) (moderation.Verdict, error) {
					if scenario == "delivery-block" && r.Stage == moderation.Output && r.Text == "reading" {
						return moderation.Verdict{Block: true}, nil
					}
					if r.Stage == moderation.Output && strings.Contains(r.Text, nextArgs()) {
						reviewed++
						if scenario == "unavailable" {
							return moderation.Verdict{}, errors.New("offline")
						}
						return moderation.Verdict{Block: scenario == "reject"}, nil
					}
					return moderation.Verdict{}, nil
				})}
				if unified {
					opts.UnifiedRead = app.EntryARollout{"biz": 100}
					opts.ManagedCallLimits = map[string]int64{"biz": int64(rounds)}
				}
				bus := live.NewMemBus()
				snapshots := 0
				opts.Live = subscribedDraft{Bus: bus, snapshot: func(d live.Delta) {
					c, cancel := context.WithTimeout(ctx, time.Second)
					defer cancel()
					sink := new(entrySink)
					err := (feed.Source{Log: stores.Log, Live: bus}).Stream(c, &session.State{SessionID: d.SessionID, Seq: d.AfterSeq}, d.AfterSeq, sink)
					if !errors.Is(err, errStopWorker) || !sink.draft.Snapshot || sink.draft.Text != d.Text || sink.draft.Generation != d.Generation {
						t.Errorf("订阅草稿不一致 %v", err)
					}
					snapshots++
				}}
				core := app.NewCore(stores, opts)
				sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "u", Agent: "a"})
				executionMust(t, err)
				sub, err := core.Service.Submit(ctx, sid, model.TextBlocks(input))
				executionMust(t, err)
				cfg := core.WorkerConfig("first", workqueue.Pool{}, nil)
				if unified && recoverCall {
					cfg.ExecutionService = crashDecision{cfg.ExecutionService, "lost"}
				}
				w := runtime.New(cfg)
				restarted := false
				did := true
				for i := 0; did && i < 30; i++ {
					did, err = w.Step(ctx)
					executionMust(t, err)
					if !restarted && calls == 1 && recoverCall {
						restarted = true
						clk.Advance(time.Minute)
						w = runtime.New(core.WorkerConfig("next", workqueue.Pool{}, nil))
					}
				}
				st, err := core.Service.Load(ctx, sid)
				executionMust(t, err)
				if reviewed != rounds {
					t.Fatalf("完整参数审核次数 %d", reviewed)
				}
				if scenario == "reject" || scenario == "unavailable" || scenario == "checker" {
					arts, err := core.Artifacts.Meta.List(ctx, sid)
					executionMust(t, err)
					if len(arts) != 0 {
						t.Fatal("审核未通过却写入了工件")
					}
				}
				if (st.Executions[sub.RunID] != nil) != unified {
					t.Fatal("入口不符")
				}
				status := st.Run(sub.RunID).Status
				wantStatus, wantCalls, wantInvoked := session.RunCompleted, rounds+1, rounds
				switch scenario {
				case "reject":
					wantCalls, wantInvoked = 1, 0
				case "unavailable":
					wantStatus, wantCalls, wantInvoked = session.RunSuspended, 1, 0
				case "checker", "revoked", "delivery-block":
					if scenario == "checker" {
						wantInvoked = 0
					}
					if unified {
						wantStatus, wantCalls, wantInvoked = session.RunFailed, 1, 0
					}
				}
				if status != wantStatus || calls != wantCalls || invoked != wantInvoked {
					t.Fatalf("status=%v calls=%d checked=%d invoked=%d", status, calls, checks, invoked)
				}
				events, err := stores.Log.Read(ctx, sid, 0, 100)
				executionMust(t, err)
				if unified && scenario == "large-args" {
					if !slices.ContainsFunc(events, func(e *v1.Event) bool {
						p := e.GetProposalAccepted()
						return len(p.GetWaitEffectIds()) == 1 && len(p.GetExactSnapshot()) == 0 && p.GetExactSnapshotArtifactRef() != ""
					}) {
						t.Fatal("大参数未使用精确快照引用")
					}
				}
				if unified && status.Terminal() {
					ex := st.Executions[sub.RunID]
					if ex.Active || len(ex.PendingEffectIDs(st)) != 0 {
						t.Errorf("悬空执行 active=%v pending=%v", ex.Active, ex.PendingEffectIDs(st))
					}
					if scenario == "revoked" || scenario == "delivery-block" {
						var waiting []string
						for _, e := range events {
							waiting = append(waiting, e.GetProposalAccepted().GetWaitEffectIds()...)
						}
						if len(waiting) != 1 {
							t.Fatalf("未找到已采纳的只读调用 %v", waiting)
						}
						row, err := stores.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: waiting[0]})
						executionMust(t, err)
						if row.CancelDisposition != effect.CancelledBeforeDispatch || row.OutcomeKnowledge != effect.FailedConfirmed {
							t.Errorf("未派发调用未终结 %v %v", row.CancelDisposition, row.OutcomeKnowledge)
						}
						b, err := stores.Budgets.GetBudget(ctx, "biz", "u", sub.RunID)
						executionMust(t, err)
						if b.Reserved["calls"] != 0 || b.Consumed["calls"] != 0 {
							t.Errorf("拒绝后仍占用预算 %+v", b)
						}
					}
				}
				if scenario == "mixed" && snapshots != 2 {
					t.Fatalf("草稿数 %d", snapshots)
				}
				if unified && checks < 2*wantInvoked {
					t.Fatal("缺少执行前复查")
				}
				for _, e := range events {
					if p := e.GetProposalAccepted(); p != nil && (len(p.ExactSnapshot) > session.MaxExactSnapshotBytes || wantInvoked == 0 && scenario != "revoked" && scenario != "delivery-block" && len(p.ExactSnapshot) > 0) {
						t.Fatal("不应持久化该快照")
					}
				}
				if unified {
					read := func(after uint64) []*v1.Event {
						c, cancel := context.WithTimeout(ctx, time.Second)
						defer cancel()
						sink := new(entrySink)
						err := (feed.Source{Log: stores.Log, Live: live.Discard{}}).Stream(c, st, after, sink)
						if !errors.Is(err, errStopWorker) {
							t.Fatal(err)
						}
						return sink.events
					}
					public := read(0)
					var texts []string
					for _, e := range public {
						if e.GetProposalAccepted() != nil {
							t.Fatal("公开流泄漏快照")
						}
						if d := e.GetOutputDelivered(); d != nil {
							texts = append(texts, string(d.ParamsJson))
						}
					}
					if scenario == "reject" && !slices.ContainsFunc(public, func(e *v1.Event) bool { return e.GetContentModerated() != nil }) {
						t.Fatal("未记录拦截")
					}
					if scenario == "reject" && (len(texts) != 1 || !strings.Contains(texts[0], moderation.Refusal)) {
						t.Fatal("缺少受控拒答")
					}
					if wantInvoked > 0 {
						want := `{"text":"done"}`
						if scenario == "mixed" {
							want = `{"text":"reading"}|` + want
						}
						if strings.Join(texts, "|") != want {
							t.Fatalf("交付 %v", texts)
						}
						if m, err := runtime.Transcript(st, 0, cfg.HistoryRendering); err != nil || len(m) != 1+len(texts) || model.Text(m[len(m)-1].Content) != "done" {
							t.Fatal("历史缺失或重复")
						}
					} else if strings.Contains(strings.Join(texts, ""), "reading") {
						t.Fatal("拒绝后显示原文")
					}
					if len(public) < 2 {
						t.Fatalf("公开事件不足 %d", len(public))
					}
					if scenario == "mixed" {
						first := slices.IndexFunc(public, func(e *v1.Event) bool { return e.GetOutputDelivered() != nil })
						resumed := read(public[first].Seq)
						if len(resumed) != 2 || string(resumed[0].GetOutputDelivered().GetParamsJson()) != `{"text":"done"}` || resumed[1].GetRunCompleted() == nil {
							t.Fatalf("断线恢复 %v", resumed)
						}
					}
					tail := read(public[len(public)-2].Seq)
					if len(tail) != 1 || tail[0].Seq != public[len(public)-1].Seq {
						t.Fatal("续订重复或丢失")
					}
				}
			})
		}
	}
}

func TestUnifiedDelegationReply(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "parent", Version: "1", Model: "echo/parent", Capabilities: []string{"agent:child"}}, &agentdef.Def{Name: "child", Version: "1", Model: "echo/child"})
	executionMust(t, err)
	parent, child := 0, 0
	provider := parityProvider(func(r *model.Request) *model.Response {
		if r.Model == "echo/child" {
			child++
			return &model.Response{Content: model.TextBlocks("实际子任务正文")}
		}
		parent++
		if parent == 1 {
			return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "agent__child", ArgumentsJson: `{"task":"read"}`}}}
		}
		m := r.Messages[len(r.Messages)-1]
		if m.Role != model.RoleTool || model.Text(m.Content) != "实际子任务正文" {
			t.Errorf("委托回传 %q", model.Text(m.Content))
		}
		return &model.Response{Content: model.TextBlocks("done")}
	})
	core := app.NewCore(app.Memory(clk), app.Options{Agents: agents, Clock: clk, IDs: ids.Sequential, Model: provider, UnifiedText: app.EntryARollout{"biz": 100}})
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "u", Agent: "parent"})
	executionMust(t, err)
	sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("delegate"))
	executionMust(t, err)
	w := runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil))
	runWorkerSteps(t, w, 40, func() bool {
		st, err := core.Service.Load(ctx, sid)
		executionMust(t, err)
		return st.Run(sub.RunID).Status.Terminal()
	})
	st, err := core.Service.Load(ctx, sid)
	executionMust(t, err)
	if child != 1 || parent != 2 || st.Run(sub.RunID).Status != session.RunCompleted {
		t.Fatalf("parent=%d child=%d status=%v", parent, child, st.Run(sub.RunID).Status)
	}
}

func TestUnifiedReplyRedoScope(t *testing.T) {
	for _, scope := range []string{"session", "run"} {
		t.Run(scope, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1000, 0))
			agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any", Context: agentdef.Context{Scope: scope}})
			executionMust(t, err)
			calls := 0
			provider := parityProvider(func(r *model.Request) *model.Response {
				calls++
				var got []string
				for _, m := range r.Messages {
					got = append(got, model.Text(m.Content))
				}
				want := "first"
				if calls == 3 {
					want = "next"
					if scope == "session" {
						want = "first,answer2,next"
					}
				}
				if strings.Join(got, ",") != want {
					t.Errorf("上下文 %v，期望 %s", got, want)
				}
				return &model.Response{Content: model.TextBlocks(fmt.Sprintf("answer%d", calls))}
			})
			core := app.NewCore(app.Memory(clk), app.Options{Agents: agents, Clock: clk, IDs: ids.Sequential, Model: provider, UnifiedText: app.EntryARollout{"biz": 100}})
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "u", Agent: "a"})
			executionMust(t, err)
			w := runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil))
			run := func(sub *service.SubmitResult, err error) string {
				executionMust(t, err)
				runWorkerSteps(t, w, 16, func() bool {
					st, err := core.Service.Load(ctx, sid)
					executionMust(t, err)
					return st.Run(sub.RunID).Status == session.RunCompleted && st.Executions[sub.RunID] != nil
				})
				return sub.RunID
			}
			first := run(core.Service.Submit(ctx, sid, model.TextBlocks("first")))
			run(core.Service.Redo(ctx, sid, "redo", first))
			run(core.Service.Submit(ctx, sid, model.TextBlocks("next")))
			if calls != 3 {
				t.Fatal(calls)
			}
		})
	}
}
