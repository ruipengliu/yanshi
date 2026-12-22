package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/memory"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/lifecycle"
	"yanshi/internal/model"
	"yanshi/internal/revocation"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

type sourceWriteEmbedder func(context.Context) error

func (f sourceWriteEmbedder) Embed(ctx context.Context, _ string, _ []string) ([][]float32, error) {
	return [][]float32{{1}}, f(ctx)
}

func TestWorkerSourceBoundMemory(t *testing.T) {
	for _, mode := range []string{"whole text", "revoked after started", "revoked during save", "deleted after started",
		"memory loses authority", "too long with whitespace", "legacy without policy", "stdloop without policy", "stdloop without revocation authority"} {
		t.Run(mode, func(t *testing.T) {
			raw := "  好的。另外记一下，我爱喝茉莉花茶。\n"
			original := `{"category":"preference","content":"用户爱喝茉莉花茶"}`
			if mode == "too long with whitespace" {
				text := strings.Repeat("茶", memory.MaxContentRunes)
				raw = text + "\n"
				original = fmt.Sprintf(`{"category":"preference","content":%q}`, text)
			}
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			stores := app.Memory(clk)
			reg, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "memorytest/any", Capabilities: []string{"memory_save"}})
			if err != nil {
				t.Fatal(err)
			}
			provider := &memoryDisclosureModel{firstCalls: []*v1.ToolCall{{Capability: "memory_save", ArgumentsJson: original}}}
			core := app.NewCore(stores, app.Options{Clock: clk, Agents: reg, Model: provider})
			sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "a"})
			if err != nil {
				t.Fatal(err)
			}
			st, err := core.Store.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			// 用真实日志形状记录前一 Run 的设备读取，再通过正常入口提交本人输入。
			err = core.Store.Commit(ctx, st,
				&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "prior", Input: model.TextBlocks("看一下设备上的文件")}}},
				&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "prior", Attempt: 1}}},
				&v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: "prior", Attempt: 1,
					ToolCalls: []*v1.ToolCall{{CallId: "file", Capability: "phone__read_file", ArgumentsJson: "{}"}}}}},
				&v1.Event{Payload: &v1.Event_ToolCallStarted{ToolCallStarted: &v1.ToolCallStarted{RunId: "prior", Attempt: 1, CallId: "file", NodeId: "phone"}}},
				session.ExternalResult("prior", "file", model.TextBlocks("文件：本周五提交报销。"), false),
				&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: "prior", Attempt: 1}}},
			)
			if err != nil {
				t.Fatal(err)
			}
			cfg := core.WorkerConfig("worker", workqueue.Pool{}, nil)
			switch mode {
			case "legacy without policy":
				cfg.Policy = nil
				core.Service.Policy = nil
				cfg.ExecutionDecider = nil
				cfg.Loop = runtime.ModelLoop{Model: provider}
			case "stdloop without policy":
				cfg.Policy = nil
				core.Service.Policy = nil
			case "stdloop without revocation authority":
				cfg.Policy.Revocations = nil
			}
			run, err := core.Service.SubmitWithID(ctx, sid, "input", model.TextBlocks(raw))
			if err != nil {
				t.Fatal(err)
			}
			revoke := func(ctx context.Context) error {
				_, err := stores.Revocations.Revoke(ctx, revocation.Record{
					Key:       revocation.Key{BusinessLine: "biz", EndUser: "user", Kind: "input", ID: "input"},
					SessionID: sid, MinValidEpoch: 1, RevokedAt: clk.Now(), UpdatedAt: clk.Now(),
				})
				return err
			}
			worker := runtime.New(cfg)
			var offeredBinding, started, changed, approved, finished bool
			var cid string
			for range 30 {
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
				cid = c.Call.GetCallId()
				offeredBinding = c.Call.GetSourceBinding() != nil
				if c.Approval != nil {
					approved = true
					break
				}
				if c.Started() && !started {
					started = true
					if c.SourceBindingSHA256 == "" || c.Call.GetArgumentsJson() != original {
						t.Fatal("Started did not bind the command or preserve the original parameters")
					}
					switch mode {
					case "revoked after started":
						err = revoke(ctx)
						changed = true
					case "revoked during save":
						core.Memory.Policy.EmbedModel = "test"
						core.Memory.Policy.Embedder = sourceWriteEmbedder(func(ctx context.Context) error {
							changed = true
							return revoke(ctx)
						})
					case "deleted after started":
						err = core.Service.Delete(ctx, sid, lifecycle.ReasonErasure, "")
						changed = true
					case "memory loses authority":
						core.Memory.Disclosure = nil
						changed = true
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				if c.Done {
					finished = true
					break
				}
				if changed && mode == "deleted after started" {
					if _, err := worker.Step(ctx); err != nil {
						t.Fatal(err)
					}
					break
				}
			}
			hits, err := core.Memory.List(ctx, "biz", "user", "", "", false, 10)
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "whole text":
				if !started || !finished || approved || len(hits) != 1 || hits[0].Content != raw || hits[0].SourceCall != cid {
					t.Fatalf("wanted a single exact, unapproved write; started=%t finished=%t approved=%t hits=%+v", started, finished, approved, hits)
				}
			case "legacy without policy", "stdloop without policy", "stdloop without revocation authority":
				if offeredBinding != (mode != "legacy without policy") || !approved || started || finished || len(hits) != 0 || st.HasDisclosureConstraints() {
					t.Fatalf("legacy path did not gate: approval=%t started=%t writes=%d", approved, started, len(hits))
				}
			case "too long with whitespace":
				last := st.History[len(st.History)-1].GetToolResult()
				if !offeredBinding || !finished || started || approved || len(hits) != 0 ||
					!last.GetIsError() || !strings.Contains(model.Text(last.GetContent()), "content longer than") {
					t.Fatal("the whole block should exceed the limit before Started")
				}
			default:
				if !started || !changed || approved || len(hits) != 0 {
					t.Fatalf("invalidated write: started=%t changed=%t approval=%t writes=%d", started, changed, approved, len(hits))
				}
				if mode == "deleted after started" {
					if _, err := core.Service.Load(ctx, sid); !errors.Is(err, service.ErrNotFound) {
						t.Fatalf("deleted session visible: %v", err)
					}
				} else if !finished {
					t.Fatal("revoked call did not terminate")
				}
			}
		})
	}
}
