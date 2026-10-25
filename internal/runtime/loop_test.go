package runtime_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/ids"
	"yanshi/internal/loop"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/node"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

type loopFunc func(context.Context, string, string, *v1.LoopStepRequest) (*v1.LoopStepResponse, error)

func (f loopFunc) Step(ctx context.Context, name, bl string, req *v1.LoopStepRequest) (*v1.LoopStepResponse, error) {
	return f(ctx, name, bl, req)
}

func TestExternalLoopCannotReferenceForeignArtifact(t *testing.T) {
	var block *v1.ContentBlock
	e := newLoopEnv(t, loopFunc(func(context.Context, string, string, *v1.LoopStepRequest) (*v1.LoopStepResponse, error) {
		return &v1.LoopStepResponse{Content: []*v1.ContentBlock{block}}, nil
	}))
	other, err := e.core.Service.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: "v", Agent: "day"})
	if err != nil {
		t.Fatal(err)
	}
	meta, err := e.core.Artifacts.Put(context.Background(), other, "secret.txt", "text/plain", strings.NewReader("secret"))
	if err != nil {
		t.Fatal(err)
	}
	block = meta.Block()
	w := e.worker("w")
	e.steps(w, 1)
	if _, err := w.Step(context.Background()); err == nil {
		t.Fatal("accepted a different Session's artifact")
	}
	if e.load().Active().Turns != 0 {
		t.Fatal("foreign artifact reached the log")
	}
}

func TestExternalLoopUsesApprovalAndAllowlist(t *testing.T) {
	for _, allowed := range []bool{false, true} {
		t.Run(map[bool]string{false: "denied capability", true: "approval"}[allowed], func(t *testing.T) {
			effects := 0
			e := newLoopEnv(t, loopFunc(func(_ context.Context, _, _ string, q *v1.LoopStepRequest) (*v1.LoopStepResponse, error) {
				if q.GetTurn() == 1 {
					return &v1.LoopStepResponse{ToolCalls: []*v1.ToolCall{{Capability: "send", ArgumentsJson: "{}"}}}, nil
				}
				return &v1.LoopStepResponse{Content: model.TextBlocks("done")}, nil
			}))
			e.core.Catalog.Local = capability.NewRegistry(capability.Func{S: capability.Spec{Name: "send", Risk: v1.Risk_RISK_HIGH}, Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
				effects++
				return model.TextBlocks("sent"), nil
			}})
			if allowed {
				d, _ := e.core.Service.Agents.Get(e.load().Agent)
				d.Capabilities = []string{"send"}
			}
			w := e.worker("w")
			e.steps(w, 6)
			if effects != 0 {
				t.Fatal("loop bypassed approval or allowlist")
			}
			if allowed {
				st := e.load()
				if st.Active() == nil || !st.Active().Calls[0].AwaitingApproval() {
					t.Fatal("missing approval")
				}
				if err := e.core.Service.Decide(context.Background(), e.sid, st.Active().Calls[0].Call.GetCallId(), true, "test"); err != nil {
					t.Fatal(err)
				}
				e.steps(w, 10)
				if effects != 1 {
					t.Fatal("approved call did not execute exactly once")
				}
			} else if e.load().Active() != nil {
				t.Fatal("denied capability stalled the run")
			}
		})
	}
}

func TestExternalLoopOutputModerationDropsStateAndCalls(t *testing.T) {
	e := newLoopEnv(t, loopFunc(func(context.Context, string, string, *v1.LoopStepRequest) (*v1.LoopStepResponse, error) {
		return &v1.LoopStepResponse{Content: model.TextBlocks("【违规测试】"), State: []byte("【违规测试】"), ToolCalls: []*v1.ToolCall{{Capability: "clock_now", ArgumentsJson: "{}"}}}, nil
	}))
	cfg := e.core.WorkerConfig("w", workqueue.Pool{}, nil)
	cfg.Moderator = moderation.Mock{}
	e.steps(runtime.New(cfg), 6)
	for _, ev := range e.load().History {
		if m := ev.GetAssistantMessage(); m != nil && (model.Text(m.GetContent()) != moderation.Refusal || len(m.GetToolCalls()) != 0 || len(m.GetLoopState()) != 0) {
			t.Fatal("blocked loop output or state reached log")
		}
	}
}

func TestExternalLoopContinuousFailuresUseStepErrorBudget(t *testing.T) {
	e := newLoopEnv(t, loopFunc(func(context.Context, string, string, *v1.LoopStepRequest) (*v1.LoopStepResponse, error) {
		return nil, context.DeadlineExceeded
	}))
	cfg := e.core.WorkerConfig("w", workqueue.Pool{}, nil)
	cfg.StepErrorBudget = time.Second
	w := runtime.New(cfg)
	e.steps(w, 1)
	_, _ = w.Step(context.Background())
	e.clk.Advance(2 * time.Second)
	_, _ = w.Step(context.Background())
	if st := e.load(); st.Active() != nil || st.Summaries()[0].Status != session.RunFailed {
		t.Fatal("loop kept retrying after StepErrorBudget")
	}
}

func newLoopEnv(t *testing.T, client loop.Client) *triggerEnv {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 10, 25, 1, 0, 0, 0, time.UTC))
	defs, err := agentdef.NewRegistry(&agentdef.Def{Name: "day", Version: "1", Model: "unused/model", Instructions: "按步骤整理", Loop: &agentdef.Loop{Server: "xinli"}, Capabilities: []string{"clock_now"}})
	if err != nil {
		t.Fatal(err)
	}
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, IDs: func(string) ids.Generator { return ids.Sequential("id") }, Agents: defs, Loops: client, Blobs: artifact.NewMemBlobs(), NodeAuth: node.InsecureDevAuth{}})
	sid, err := core.Service.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "day"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.Service.Submit(context.Background(), sid, model.TextBlocks("整理今天")); err != nil {
		t.Fatal(err)
	}
	return &triggerEnv{t, clk, core, sid}
}

func TestExternalLoopStateAndTakeover(t *testing.T) {
	var requests []*v1.LoopStepRequest
	e := newLoopEnv(t, loopFunc(func(_ context.Context, name, bl string, req *v1.LoopStepRequest) (*v1.LoopStepResponse, error) {
		requests = append(requests, proto.Clone(req).(*v1.LoopStepRequest))
		if name != "xinli" || bl != "bl" || req.GetEndUser() != "u" || req.GetSystem() != "按步骤整理" || req.GetAgent().GetName() != "day" {
			t.Fatal("lost request scope")
		}
		if req.GetTurn() == 1 {
			if len(req.GetState()) != 0 || len(req.GetTools()) != 1 || req.GetTools()[0].GetName() != "clock_now" {
				t.Fatal("invalid first step context or tools")
			}
			return &v1.LoopStepResponse{ToolCalls: []*v1.ToolCall{{CallId: "untrusted-id", Capability: "clock_now", ArgumentsJson: "{}"}}, State: []byte("opaque-secret")}, nil
		}
		if !bytes.Equal(req.GetState(), []byte("opaque-secret")) || req.GetMessages()[len(req.GetMessages())-1].GetRole() != "tool" {
			t.Fatal("committed state or tool result lost after takeover")
		}
		for _, m := range req.GetMessages() {
			if strings.Contains(model.Text(m.GetContent()), "opaque-secret") {
				t.Fatal("loop state entered transcript")
			}
		}
		return &v1.LoopStepResponse{Content: model.TextBlocks("整理好了"), State: []byte("done")}, nil
	}))
	w := e.worker("w1")
	e.steps(w, 2)
	if len(requests) != 1 || string(e.load().Active().LoopState) != "opaque-secret" {
		t.Fatal("first step was not committed")
	}
	w.Kill()
	e.clk.Advance(time.Minute)
	e.steps(e.worker("w2"), 12)
	st := e.load()
	if st.Active() != nil || len(requests) != 2 || requests[1].GetAttempt() <= requests[0].GetAttempt() || requests[1].GetTurn() != 2 {
		t.Fatalf("external run did not resume: %+v", st.Summaries())
	}
	events, err := eventlog.ReadAll(context.Background(), e.core.Stores.Log, e.sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		for _, tc := range event.GetAssistantMessage().GetToolCalls() {
			if tc.GetCallId() == "untrusted-id" {
				t.Fatal("external call id was trusted")
			}
		}
	}
	// 回放只读 Event，不再访问业务线服务。
	if replay, err := session.Reduce(events); err != nil || !session.Equal(st, replay) || len(requests) != 2 {
		t.Fatalf("replay changed state or requested the service: %v", err)
	}
}
