package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
	"yanshi/internal/workqueue/memqueue"
)

type fakeStats struct{ depths []workqueue.Depth }

func (f *fakeStats) Depths(context.Context) ([]workqueue.Depth, error) { return f.depths, nil }

func interactiveWait(bl string, d time.Duration) []workqueue.Depth {
	return []workqueue.Depth{{Class: workqueue.Class{BusinessLine: bl, Priority: workqueue.Interactive}, Ready: 3, OldestWait: d},
		{Class: workqueue.Class{BusinessLine: bl, Priority: workqueue.Background}, Ready: 100, OldestWait: time.Hour}}
}

// 交互工作等得太久时拒绝新 Run，回落到恢复阈值以下才恢复（滞回）；后台积压不影响；只拦积压的业务线。
func TestQueueAdmissionHysteresis(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Unix(1000, 0))
	stats := &fakeStats{depths: interactiveWait("bl", time.Second)}
	a := &service.QueueAdmission{Stats: stats, MaxWait: 10 * time.Second, ResumeWait: 3 * time.Second, Clock: clk}
	step := func(wait time.Duration, want bool) {
		t.Helper()
		stats.depths = interactiveWait("bl", wait)
		clk.Advance(3 * time.Second) // 超过 Refresh，重新统计
		err := a.Admit(ctx, "bl")
		if rejected := errors.Is(err, service.ErrOverloaded); rejected != want {
			t.Fatalf("wait %s: rejected = %v, want %v", wait, rejected, want)
		}
		if err := a.Admit(ctx, "other"); err != nil {
			t.Fatalf("other business line rejected: %v", err)
		}
	}
	step(time.Second, false)
	step(11*time.Second, true)
	step(5*time.Second, true) // 仍高于恢复阈值
	step(2*time.Second, false)
	step(5*time.Second, false) // 低于开始拒绝的阈值
}

// 准入只拦新 Run：进行中 Run 的插话照常接受。
func TestAdmissionRejectsNewRunsOnly(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Unix(1000, 0))
	agents, _ := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any"})
	mlog, mq := memlog.New(), memqueue.New(clk)
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clk}
	stats := &fakeStats{}
	svc := &service.Service{Store: store, Agents: agents,
		Admission: &service.QueueAdmission{Stats: stats, MaxWait: 10 * time.Second, ResumeWait: 5 * time.Second, Clock: clk}}
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Submit(ctx, sid, model.TextBlocks("first")); err != nil {
		t.Fatal(err)
	}
	stats.depths = interactiveWait("bl", time.Minute)
	clk.Advance(3 * time.Second)
	res, err := svc.Submit(ctx, sid, model.TextBlocks("steer"))
	if err != nil || !res.Steered {
		t.Fatalf("steer during overload: %+v, %v", res, err)
	}
	other, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u2", Agent: "a"})
	var ov *service.OverloadedError
	if _, err := svc.Submit(ctx, other, model.TextBlocks("new run")); !errors.As(err, &ov) || !ov.RetryAt.After(clk.Now()) {
		t.Fatalf("new run during overload: %v", err)
	}
}

// 移出投影的旧 Run 仍可按 ID 中断（无操作），重复的审批仍返回 conflict；不存在的才是 not found。
func TestTrimmedRunsKeepTheirAnswers(t *testing.T) {
	ctx := context.Background()
	agents, _ := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any"})
	mlog, mq := memlog.New(), memqueue.New(clock.Real{})
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Agents: agents}
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	var first string
	for i := range session.KeepRuns + 3 {
		res, err := svc.Submit(ctx, sid, model.TextBlocks("hi"))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = res.RunID
			st, _ := svc.Load(ctx, sid)
			call := "call_old"
			if err := store.Commit(ctx, st,
				&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: first, Attempt: 1}}},
				&v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: first, Attempt: 1,
					ToolCalls: []*v1.ToolCall{{CallId: call, Capability: "pc__send"}}}}},
				&v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{RunId: first, Attempt: 1, CallId: call}}},
			); err != nil {
				t.Fatal(err)
			}
		}
		if err := svc.Interrupt(ctx, sid, res.RunID); err != nil {
			t.Fatal(err)
		}
	}
	if st, _ := svc.Load(ctx, sid); st.Run(first) != nil {
		t.Fatal("first run was not trimmed from the projection")
	}
	if err := svc.Interrupt(ctx, sid, first); err != nil {
		t.Fatalf("interrupt of a trimmed run: %v", err)
	}
	if err := svc.Interrupt(ctx, sid, "run_nope"); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("interrupt of an unknown run: %v", err)
	}
	if err := svc.Decide(ctx, sid, "call_old", true, "u"); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("decision on a trimmed run's call: %v", err)
	}
	if err := svc.Decide(ctx, sid, "call_nope", true, "u"); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("decision on an unknown call: %v", err)
	}
}

// 设备歧义消解（ADR-0030）：没有注明来源设备的输入注明最近在前台使用的设备；已注明的不覆盖。
func TestSubmitNotesRecentDevice(t *testing.T) {
	ctx := context.Background()
	agents, _ := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any"})
	mlog, mq := memlog.New(), memqueue.New(clock.Real{})
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Agents: agents,
		RecentDevice: func(context.Context, string, string) string { return "thinkpad" }}
	sid, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "a"})
	device := func(input []*v1.ContentBlock) string {
		t.Helper()
		if _, err := svc.Submit(ctx, sid, input); err != nil {
			t.Fatal(err)
		}
		st, _ := svc.Load(ctx, sid)
		for _, e := range st.History {
			for _, b := range append(e.GetRunRequested().GetInput(), e.GetSteered().GetInput()...) {
				if u := b.GetUiContext(); u != nil && e.GetSeq() == st.Seq {
					return u.GetDevice()
				}
			}
		}
		return ""
	}
	if got := device(model.TextBlocks("打开 notes.txt")); got != "thinkpad" {
		t.Fatalf("recent device %q", got)
	}
	ui := &v1.ContentBlock{Kind: &v1.ContentBlock_UiContext{UiContext: &v1.UIContext{Device: "phone", Screen: "相册"}}}
	if got := device(append([]*v1.ContentBlock{ui}, model.TextBlocks("这张")...)); got != "phone" {
		t.Fatalf("noted device overwritten: %q", got)
	}
}

func TestSubmitRechecksAdmissionWhenSteerBecomesRun(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		delegated, exhausted bool
		want                 error
	}{
		{"overloaded", false, false, service.ErrOverloaded},
		{"quota", false, true, usage.ErrExceeded},
		{"delegated quota", true, true, usage.ErrExceeded},
		{"delegated skips admission", true, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			s, clk, sid := scheduleService(t, "UTC")
			first, err := s.Submit(ctx, sid, model.TextBlocks("first"))
			if err != nil {
				t.Fatal(err)
			}
			if tc.exhausted {
				store := usage.NewMem()
				if err := store.Record(ctx, &usage.Entry{ID: "spent", Kind: usage.Model, Model: "echo/any", BusinessLine: "bl", EndUser: "u", At: clk.Now(), Cost: usage.Yuan(2)}); err != nil {
					t.Fatal(err)
				}
				s.Quotas = &usage.Quotas{Store: store, Limits: map[string]usage.Limits{"bl": {EndUserDaily: 1}}}
			} else {
				s.Admission = &service.QueueAdmission{Stats: &fakeStats{depths: interactiveWait("bl", time.Minute)}, MaxWait: time.Second, ResumeWait: time.Millisecond, Clock: clk}
			}
			// 第一次决策是插话，追加前原 Run 被中断。冲突重算才决定是否开启新 Run。
			s.Store.Waking = &hookedWaking{WakingLog: s.Store.Waking, before: func() {
				if err := s.Interrupt(ctx, sid, first.RunID); err != nil {
					t.Fatal(err)
				}
			}}
			input := model.TextBlocks("later")
			var result *service.SubmitResult
			if tc.delegated {
				result, err = s.SubmitDelegated(ctx, sid, "new", input, nil)
			} else {
				result, err = s.SubmitWithID(ctx, sid, "new", input)
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("submit = %+v, %v, want %v", result, err, tc.want)
			}
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want != nil && (result != nil || st.Active() != nil || len(st.Runs) != 1) {
				t.Fatalf("rejected input started a run: %+v, runs %d", result, len(st.Runs))
			}
			if tc.want == nil && (result == nil || result.Steered || st.Active() == nil || st.Active().ID != result.RunID) {
				t.Fatalf("missing delegated run: %+v", result)
			}
		})
	}
}
