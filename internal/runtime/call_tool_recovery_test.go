package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/callorch"
	"yanshi/internal/call/calltask"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/model/echo"
	"yanshi/internal/moderation"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
	"yanshi/internal/workqueue/memqueue"
)

func TestCallToolRecoveryParksOnRetryableError(t *testing.T) {
	for _, name := range []string{"moderation", "quota", "quota reset elapsed"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			log := memlog.New()
			q := memqueue.New(clk)
			store := &session.Store{Log: log, Clock: clk, IDs: ids.Sequential("id"), Waking: log.Waking(q)}
			st := &session.State{SessionID: "ses_v1_000_000_s1"}
			start := &v1.Event{Payload: &v1.Event_CallStarted{CallStarted: &v1.CallStarted{CallId: "call"}}}
			if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
				BusinessLine: "bl", EndUser: "u", Agent: &v1.AgentRef{Name: "agent", Version: "1"},
			}}}, start); err != nil {
				t.Fatal(err)
			}
			fact := &v1.Event{Payload: &v1.Event_StreamToolRequested{StreamToolRequested: &v1.StreamToolRequested{
				StreamId: start.GetId(), Generation: 1, ProviderToolCallId: "tool", ToolName: "run_task", Params: []byte(`{}`),
				Provenance: v1.Provenance_PROVENANCE_MODEL_RELAY,
			}}}
			if err := store.CommitAndWake(ctx, st, fact); err != nil {
				t.Fatal(err)
			}
			wantDelay := time.Minute
			var outage error = moderation.ErrUnavailable
			if name != "moderation" {
				wantDelay = 7 * time.Minute
				reset := clk.Now().Add(time.Hour)
				if name == "quota reset elapsed" {
					reset = clk.Now()
				}
				outage = &usage.ExceededError{Period: &usage.Period{Scope: "end_user", ResetAt: reset}}
			}
			attempts := 0
			cfg := Config{Store: store, Queue: q, ID: "first", ModerationRetry: time.Minute, QuotaRecheck: 7 * time.Minute,
				RecoverCallTools: func(context.Context, *session.State) (bool, error) {
					attempts++
					return false, outage
				}}
			if worked, err := New(cfg).Step(ctx); err != nil || !worked {
				t.Fatalf("恢复应暂存工具事实：worked=%t err=%v", worked, err)
			}
			cfg.ID = "second"
			next := New(cfg)
			if worked, err := next.Step(ctx); worked || err != nil || attempts != 1 {
				t.Fatalf("退避结束前重新认领：worked=%t err=%v attempts=%d", worked, err, attempts)
			}
			clk.Advance(wantDelay)
			if worked, err := next.Step(ctx); !worked || err != nil || attempts != 2 {
				t.Fatalf("退避结束后未恢复：worked=%t err=%v attempts=%d", worked, err, attempts)
			}
		})
	}
}

type callToolInputOutage struct{ checks int }

func (m *callToolInputOutage) Check(_ context.Context, r moderation.Request) (moderation.Verdict, error) {
	if r.Stage == moderation.Input && r.Text == "待审核的任务" {
		m.checks++
		return moderation.Verdict{}, moderation.ErrUnavailable
	}
	return moderation.Verdict{}, nil
}

func TestCallToolRecoveryPreservesActiveAttempt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		partial bool
	}{
		{name: "审核不可用"},
		{name: "先接受一条再遇到审核故障", partial: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			log := memlog.New()
			q := memqueue.New(clk)
			store := &session.Store{Log: log, Clock: clk, IDs: ids.Sequential("id"), Waking: log.Waking(q)}
			st := &session.State{SessionID: "ses_v1_000_000_s1"}
			agent := &v1.AgentRef{Name: "agent", Version: "1"}
			start := &v1.Event{Payload: &v1.Event_CallStarted{CallStarted: &v1.CallStarted{CallId: "call"}}}
			if err := store.CommitAndWake(ctx, st,
				&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Agent: agent}}},
				start, &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "run", Input: model.TextBlocks("继续")}}}); err != nil {
				t.Fatal(err)
			}
			agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "agent", Version: "1", Model: "echo/model"})
			if err != nil {
				t.Fatal(err)
			}
			mod := &callToolInputOutage{}
			svc := &service.Service{Store: store, Agents: agents, Moderator: mod}
			w := New(Config{Store: store, Queue: q, ID: "w", Agents: agents, Model: echo.Provider{},
				Loop: ModelLoop{Model: echo.Provider{}}, Catalog: &capability.Catalog{Local: capability.NewRegistry()},
				RecoverCallTools: func(ctx context.Context, st *session.State) (bool, error) {
					return calltask.Recover(ctx, svc, st, "", callorch.Orchestrator{})
				}})
			if did, err := w.Step(ctx); !did || err != nil || !w.owns(w.st.Active()) {
				t.Fatalf("无法启动活跃 Run：did=%t err=%v", did, err)
			}
			lease := w.lease
			tasks := []string{"待审核的任务"}
			if tc.partial {
				tasks = append([]string{"已接受的任务"}, tasks...)
			}
			for i, task := range tasks {
				if err := svc.RecordCallToolRequest(ctx, st.SessionID, &v1.StreamToolRequested{
					StreamId: start.GetId(), Generation: uint64(i + 1), ProviderToolCallId: "tool", ToolName: callorch.RunTask,
					Params: []byte(`{"task":"` + task + `"}`),
				}); err != nil {
					t.Fatal(err)
				}
			}
			for i := range 3 {
				if did, err := w.Step(ctx); !did || err != nil || w.lease != lease {
					t.Fatalf("第 %d 步丢失活跃 Run 租约：did=%t err=%v", i+1, did, err)
				}
				state, err := store.Load(ctx, st.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				if run := state.Run("run"); run.Status == session.RunCompleted {
					if run.Attempt != 1 || run.Takeovers != 0 || mod.checks != 1 ||
						run.Steered != tc.partial || len(state.PendingCallToolRequests("")) != 1 {
						t.Fatalf("恢复干扰活跃 Run：attempt=%d takeovers=%d checks=%d steered=%t pending=%d",
							run.Attempt, run.Takeovers, mod.checks, run.Steered, len(state.PendingCallToolRequests("")))
					}
					return
				}
			}
			t.Fatal("审核不可用时活跃 Run 没有完成")
		})
	}
}

func TestCallToolQuotaParkHonorsBackgroundDeadline(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	log := memlog.New()
	q := memqueue.New(clk)
	store := &session.Store{Log: log, Clock: clk, IDs: ids.Sequential("id")}
	start := &v1.Event{Payload: &v1.Event_CallStarted{CallStarted: &v1.CallStarted{CallId: "call"}}}
	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	if err := store.Commit(ctx, st, sessionCreated(), start); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_StreamToolRequested{StreamToolRequested: &v1.StreamToolRequested{
		StreamId: start.GetId(), Generation: 1, ProviderToolCallId: "voice", ToolName: callorch.RunTask, Params: []byte(`{}`),
		Provenance: v1.Provenance_PROVENANCE_MODEL_RELAY,
	}}}); err != nil {
		t.Fatal(err)
	}
	// 投影由真实事件产生，后台调用与通话工具属于不同的截止时间。
	deadline := clk.Now().Add(time.Minute)
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "run"}}},
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "run", Attempt: 1}}},
		&v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: "run", Attempt: 1,
			ToolCalls: []*v1.ToolCall{{CallId: "device", Capability: "dev__test"}}}}},
		&v1.Event{Payload: &v1.Event_ToolCallStarted{ToolCallStarted: &v1.ToolCallStarted{RunId: "run", Attempt: 1, CallId: "device", NodeId: "dev"}}},
		&v1.Event{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: "run", Attempt: 1, CallId: "device",
			Backgrounded: &v1.Backgrounded{NodeId: "dev", Deadline: timestamppb.New(deadline)}}}},
		&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: "run", Attempt: 1}}}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	w := New(Config{Store: store, Queue: q, ID: "w", RecoverCallTools: func(context.Context, *session.State) (bool, error) {
		return false, &usage.ExceededError{Period: &usage.Period{ResetAt: clk.Now().Add(time.Hour)}}
	}})
	if did, err := w.Step(ctx); !did || err != nil {
		t.Fatalf("超额恢复：did=%t err=%v", did, err)
	}
	clk.Advance(time.Minute - time.Nanosecond)
	if _, err := q.Claim(ctx, "next", time.Minute, workqueue.Pool{}); !errors.Is(err, workqueue.ErrEmpty) {
		t.Fatalf("后台截止前被认领：%v", err)
	}
	clk.Advance(time.Nanosecond)
	if _, err := q.Claim(ctx, "next", time.Minute, workqueue.Pool{}); err != nil {
		t.Fatalf("后台截止时无法认领：%v", err)
	}
}

type callToolReadLog struct {
	*memlog.Log
	reads int
}

func (l *callToolReadLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	l.reads++
	return l.Log.Read(ctx, sid, after, limit)
}

func TestSettledAndOldCallToolsKeepIdleWorkerOffLog(t *testing.T) {
	for _, name := range []string{"已结清", "同名 Call 重开"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			log := &callToolReadLog{Log: memlog.New()}
			q := memqueue.New(clk)
			store := &session.Store{Log: log, Clock: clk, IDs: ids.Sequential("id"), Waking: log.Waking(q)}
			svc := &service.Service{Store: store}
			st := &session.State{SessionID: "ses_v1_000_000_s1"}
			start := &v1.Event{Payload: &v1.Event_CallStarted{CallStarted: &v1.CallStarted{CallId: "call"}}}
			if err := store.Commit(ctx, st, sessionCreated(), start); err != nil {
				t.Fatal(err)
			}
			if err := svc.RecordCallToolRequest(ctx, st.SessionID, &v1.StreamToolRequested{
				StreamId: start.GetId(), Generation: 1, ProviderToolCallId: "tool", ToolName: callorch.RunTask, Params: []byte(`{}`),
			}); err != nil {
				t.Fatal(err)
			}
			if err := store.Sync(ctx, st); err != nil || !st.HasCallToolRequests() {
				t.Fatalf("没有已提交的工具事实：%v", err)
			}
			if name == "已结清" {
				if changed, err := calltask.Recover(ctx, svc, st, "", callorch.Orchestrator{}); err != nil || !changed {
					t.Fatalf("未结清无效参数：changed=%t err=%v", changed, err)
				}
			} else {
				if err := store.Commit(ctx, st,
					&v1.Event{Payload: &v1.Event_CallEnded{CallEnded: &v1.CallEnded{CallId: "call"}}},
					&v1.Event{Payload: &v1.Event_CallStarted{CallStarted: &v1.CallStarted{CallId: "call"}}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.Sync(ctx, st); err != nil {
				t.Fatal(err)
			}
			recoveries := 0
			w := New(Config{Store: store, Queue: q, ID: "w", RecoverCallTools: func(ctx context.Context, st *session.State) (bool, error) {
				recoveries++
				return calltask.Recover(ctx, svc, st, "", callorch.Orchestrator{})
			}})
			lease, err := q.Claim(ctx, "w", time.Minute, workqueue.Pool{})
			if err != nil {
				t.Fatal(err)
			}
			// 从已装载的投影开始计数，隔离认领时常规加载日志的开销。
			w.lease, w.st, w.renewed = lease, st, clk.Now()
			log.reads = 0
			if did, err := w.Step(ctx); !did || err != nil || log.reads != 0 || recoveries != 0 {
				t.Fatalf("空闲步读取日志 %d 次，进入恢复 %d 次：did=%t err=%v", log.reads, recoveries, did, err)
			}
		})
	}
}
