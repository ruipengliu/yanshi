package memorycompat

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	l1 "yanshi/internal/agent/memory"
	"yanshi/internal/capability"
	"yanshi/internal/capability/capname"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/memory"
	"yanshi/internal/model"
	"yanshi/internal/policy"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue/memqueue"
)

type oneTool struct{ name, args string }

func (m oneTool) Generate(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
	return &model.Response{ToolCalls: []*v1.ToolCall{{CallId: "c1", Capability: m.name, ArgumentsJson: m.args}}}, nil
}

func memoryToolWorker(t *testing.T, clk clock.Clock, cap capability.Capability, args string) (*runtime.Worker, *service.Service, string) {
	t.Helper()
	log, queue := memlog.New(), memqueue.New(clk)
	store := &session.Store{Log: log, Waking: log.Waking(queue), IDs: ids.Sequential("event"), Clock: clk}
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "test/a", Capabilities: []string{cap.Spec().Name}})
	if err != nil {
		t.Fatal(err)
	}
	svc := &service.Service{Store: store, Agents: agents}
	sid, err := svc.Create(t.Context(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Submit(t.Context(), sid, model.TextBlocks("执行记忆工具")); err != nil {
		t.Fatal(err)
	}
	m := oneTool{cap.Spec().Name, args}
	return runtime.New(runtime.Config{ID: "worker", Store: store, Queue: queue, Agents: agents, Model: m,
		Loop: runtime.ModelLoop{Model: m}, Catalog: &capability.Catalog{Local: capability.NewRegistry(cap)}}), svc, sid
}

func stepUntilToolEvent(t *testing.T, worker *runtime.Worker, svc *service.Service, sid string, match func(*v1.Event) bool) *v1.Event {
	t.Helper()
	for range 20 {
		if _, err := worker.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
		events, err := svc.Store.Log.Read(t.Context(), sid, 0, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range events {
			if match(e) {
				return e
			}
		}
	}
	t.Fatal("工具未产生预期事件")
	return nil
}

func TestMemoryWorkerBindsApprovalAndExecution(t *testing.T) {
	for _, tc := range []struct{ name, tool string }{
		{"approved", capname.MemorySaveCapability}, {"changed-write", capname.MemorySaveCapability},
		{"changed-projection", capname.MemorySaveCapability}, {"changed-delete", capname.MemoryForgetCapability},
		{"approved-delete", capname.MemoryForgetCapability},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			store := l1.NewMemStore()
			component := New(&memory.Authority{Store: store, Clock: clk, IDs: ids.Sequential("mem")}, &l1.Service{Clock: clk})
			args := `{"category":"profile","content":"用户住在北京"}`
			if tc.tool == capname.MemoryForgetCapability {
				args = `{"id":"approved"}`
				for _, id := range []string{"approved", "other"} {
					if err := store.Put(ctx, &memory.Memory{ID: id, Category: l1.Profile, BusinessLine: "bl", EndUser: "u"}, nil); err != nil {
						t.Fatal(err)
					}
				}
			}
			caps := l1.Capabilities(component.Policy)
			index := slices.IndexFunc(caps, func(c capability.Capability) bool { return c.Spec().Name == tc.tool })
			actual := caps[index]
			spec := actual.Spec()
			spec.Risk = v1.Risk_RISK_HIGH
			checked, invoked := false, false
			tool := component.bindCapability(capability.Func{S: spec,
				Pre: func(ctx context.Context, inv capability.Invocation) error {
					checked = true
					if memory.EditorFromContext(ctx) != nil || memory.ForgetterFromContext(ctx) != nil || inv.State != nil {
						t.Fatal("审批前的预检查持有写权限或可变投影")
					}
					return actual.(capability.Checker).Check(ctx, inv)
				},
				Fn: func(ctx context.Context, inv capability.Invocation) ([]*v1.ContentBlock, error) {
					invoked = true
					switch tc.name {
					case "changed-write":
						_, err := memory.EditorFromContext(ctx).Save(memory.WriteRequest{Category: l1.Profile, Content: "用户住在深圳"}, memory.WriteOptions{Max: 10})
						return nil, err
					case "changed-delete":
						return nil, memory.ForgetterFromContext(ctx).Forget("other")
					default:
						return actual.Invoke(ctx, inv)
					}
				},
			})
			worker, svc, sid := memoryToolWorker(t, clk, tool, args)
			approval := stepUntilToolEvent(t, worker, svc, sid, func(e *v1.Event) bool { return e.GetApprovalRequested() != nil })
			before, err := store.Count(ctx, "bl", "u", clk.Now())
			if err != nil || !checked || invoked || (tc.tool == capname.MemorySaveCapability && before != 0) ||
				(tc.tool == capname.MemoryForgetCapability && before != 2) {
				t.Fatalf("审批前的存储状态 count=%d err=%v checked=%v invoked=%v", before, err, checked, invoked)
			}
			if err := svc.Decide(ctx, sid, approval.GetApprovalRequested().GetCallId(), true, "u"); err != nil {
				t.Fatal(err)
			}
			if tc.name == "changed-projection" {
				// 内存日志与活动投影共享调用对象，替换参数也不能改变审批事件中的摘要。
				events, err := svc.Store.Log.Read(ctx, sid, 0, 100)
				if err != nil {
					t.Fatal(err)
				}
				for _, e := range events {
					for _, c := range e.GetAssistantMessage().GetToolCalls() {
						c.ArgumentsJson = `{"category":"profile","content":"用户住在深圳"}`
					}
				}
			}
			result := stepUntilToolEvent(t, worker, svc, sid, func(e *v1.Event) bool { return e.GetToolResult() != nil }).GetToolResult()
			allowed := tc.name == "approved" || tc.name == "approved-delete"
			want := before
			if tc.name == "approved" {
				want++
			} else if tc.name == "approved-delete" {
				want--
			}
			if after, err := store.Count(ctx, "bl", "u", clk.Now()); err != nil || after != want || result.GetIsError() == allowed ||
				(tc.name == "changed-projection" && invoked) {
				t.Fatalf("审批后结果 %v，count=%d err=%v invoked=%v", result, after, err, invoked)
			}
		})
	}
}

func TestMemoryCandidateReceiptKeepsConsentSource(t *testing.T) {
	for _, name := range []string{"success", "error"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			store := l1.NewMemStore()
			component := New(&memory.Authority{Store: store, Grants: memory.NewMemGrants(), Clock: clk, IDs: ids.Sequential("mem")}, &l1.Service{Clock: clk})
			component.Health = func(context.Context, string, string) (bool, error) { return true, nil }
			const body = "用户花生过敏"
			if err := store.Put(ctx, &memory.Memory{ID: "old", Category: l1.Health, BusinessLine: "origin", EndUser: "u", Content: body}, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := component.CreateGrant(ctx, "u", "origin", "bl", []memory.Category{l1.Health}, time.Time{}); err != nil {
				t.Fatal(err)
			}
			tool := component.bindCapability(capability.Func{S: l1.Capabilities(component.Policy)[2].Spec(),
				Fn: func(ctx context.Context, _ capability.Invocation) ([]*v1.ContentBlock, error) {
					hits, err := memory.ReaderFromContext(ctx).Candidates(memory.Query{Limit: 1})
					if err != nil || len(hits) != 1 {
						t.Fatalf("候选读取 %v，%v", hits, err)
					}
					if name == "error" {
						return nil, errors.New(hits[0].Content)
					}
					return model.TextBlocks(hits[0].Content), nil
				},
			})
			worker, svc, sid := memoryToolWorker(t, clk, tool, `{"query":""}`)
			e := stepUntilToolEvent(t, worker, svc, sid, func(e *v1.Event) bool { return e.GetToolResult() != nil })
			taint := session.TaintFromEnvelope(e.GetEnvelope())
			if res := e.GetToolResult(); model.Text(res.GetContent()) != body || res.GetIsError() != (name == "error") ||
				!slices.Equal(taint.ConsentOrigins, []policy.ConsentOrigin{{Kind: consent.Health, BusinessLine: "origin"}}) ||
				!slices.Contains(taint.Labels, "origin:bl:origin") || len(taint.Sources) != 1 || taint.Sources[0].ID != "old" {
				t.Fatalf("工具回执或来源不匹配 %v，%+v", res, taint)
			}
		})
	}
}
