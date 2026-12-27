package service_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type fakeStats struct{ depths []workqueue.Depth }

func (f *fakeStats) Depths(context.Context) ([]workqueue.Depth, error) { return f.depths, nil }

func interactiveWait(bl string, d time.Duration) []workqueue.Depth {
	return []workqueue.Depth{{Class: workqueue.Class{BusinessLine: bl, Priority: workqueue.Interactive}, Ready: 3, OldestWait: d},
		{Class: workqueue.Class{BusinessLine: bl, Priority: workqueue.Background}, Ready: 100, OldestWait: time.Hour}}
}

// 交互工作等得太久时拒绝新 Execution，回落到恢复阈值以下才恢复（滞回）；后台积压不影响；只拦积压的业务线。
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

// 准入只拦新 Execution：进行中 Execution 的插话照常接受。
func TestAdmissionRejectsNewRunsOnly(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Unix(1000, 0))
	mlog, mq := memlog.New(), memqueue.New(clk)
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clk}
	stats := &fakeStats{}
	svc := &service.Service{Store: store, Targets: serviceTargets(t, "a"),
		Admission: &service.QueueAdmission{Stats: stats, MaxWait: 10 * time.Second, ResumeWait: 5 * time.Second, Clock: clk}}
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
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
	other, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u2", TargetID: "a"})
	var ov *service.OverloadedError
	if _, err := svc.Submit(ctx, other, model.TextBlocks("new run")); !errors.As(err, &ov) || !ov.RetryAt.After(clk.Now()) {
		t.Fatalf("new run during overload: %v", err)
	}
}

// 终态 Execution 仍可按 ID 中断（无操作），不存在的返回 not found。
func TestTrimmedRunsKeepTheirAnswers(t *testing.T) {
	ctx := context.Background()
	mlog, mq := memlog.New(), memqueue.New(clock.Real{})
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Targets: serviceTargets(t, "a")}
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	var first string
	for i := range 5 {
		res, err := svc.Submit(ctx, sid, model.TextBlocks("hi"))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = res.ExecID
		}
		if err := svc.Interrupt(ctx, sid, res.ExecID); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.Interrupt(ctx, sid, first); err != nil {
		t.Fatalf("interrupt of a terminal exec: %v", err)
	}
	if err := svc.Interrupt(ctx, sid, "exec_nope"); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("interrupt of an unknown exec: %v", err)
	}
}

// 设备歧义消解：没有注明来源设备的输入注明最近在前台使用的设备；已注明的不覆盖。
func TestSubmitNotesRecentDevice(t *testing.T) {
	ctx := context.Background()
	mlog, mq := memlog.New(), memqueue.New(clock.Real{})
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Sequential("id"), Clock: clock.Real{}}
	svc := &service.Service{Store: store, Targets: serviceTargets(t, "a"),
		RecentDevice: func(context.Context, string, string) string { return "thinkpad" }}
	sid, _ := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	device := func(input []*v2.ContentBlock) string {
		t.Helper()
		if _, err := svc.Submit(ctx, sid, input); err != nil {
			t.Fatal(err)
		}
		st, _ := svc.Load(ctx, sid)
		for _, e := range st.ContextFacts {
			for _, b := range e.GetInputAccepted().GetInput() {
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
	ui := &v2.ContentBlock{Kind: &v2.ContentBlock_UiContext{UiContext: &v2.UIContext{Device: "phone", Screen: "相册"}}}
	if got := device(append([]*v2.ContentBlock{ui}, model.TextBlocks("这张")...)); got != "phone" {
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
			// 第一次决策是插话，追加前原 Execution 被中断。冲突重算才决定是否开启新 Execution。
			s.Store.Waking = &hookedWaking{WakingLog: s.Store.Waking, before: func() {
				if err := s.Interrupt(ctx, sid, first.ExecID); err != nil {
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
			if tc.want != nil && (result != nil || st.Active() != nil || st.Executions.Len() != 1) {
				t.Fatalf("rejected input started an exec: %+v, execs %d", result, st.Executions.Len())
			}
			if tc.want == nil && (result == nil || result.Steered || st.Active() == nil || st.Active().ExecID != result.ExecID) {
				t.Fatalf("missing delegated exec: %+v", result)
			}
		})
	}
}

type blockingStats struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
	ctxErr  atomic.Value
	depths  []workqueue.Depth
}

func (b *blockingStats) Depths(ctx context.Context) ([]workqueue.Depth, error) {
	b.calls.Add(1)
	select {
	case <-b.started:
	default:
		close(b.started)
	}
	<-b.release
	if err := ctx.Err(); err != nil {
		b.ctxErr.Store(err.Error())
		return nil, err
	}
	return b.depths, nil
}

func TestQueueAdmissionNonBlockingAndCancelledCtx(t *testing.T) {
	clk := clock.NewFake(time.Unix(1000, 0))
	stats := &blockingStats{
		started: make(chan struct{}),
		release: make(chan struct{}),
		depths:  interactiveWait("bl", time.Minute),
	}
	a := &service.QueueAdmission{Stats: stats, MaxWait: 5 * time.Second, ResumeWait: time.Second, Clock: clk}

	// 取消调用方 ctx 不应取消传入 Depths 的上下文，也不应引起 fail-open 绕过。
	reqCtx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	firstErr := make(chan error, 1)
	wg.Go(func() {
		firstErr <- a.Admit(reqCtx, "bl")
	})
	<-stats.started
	cancel()

	// 刷新进行中时，并发调用方应立即返回而不阻塞在 Depths 上。
	concurrentDone := make(chan error, 1)
	wg.Go(func() {
		concurrentDone <- a.Admit(t.Context(), "bl")
	})
	select {
	case err := <-concurrentDone:
		if err != nil {
			t.Fatalf("concurrent caller during initial refresh got unexpected error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("concurrent Admit blocked while Depths was refreshing")
	}

	close(stats.release)
	wg.Wait()
	if got := stats.ctxErr.Load(); got != nil {
		t.Fatalf("Depths context was cancelled by caller: %v", got)
	}
	if err := <-firstErr; !errors.Is(err, service.ErrOverloaded) {
		t.Fatalf("expected ErrOverloaded after refresh despite cancelled caller ctx, got %v", err)
	}
	if stats.calls.Load() != 1 {
		t.Fatalf("expected singleflight Depths call count = 1, got %d", stats.calls.Load())
	}
}

type sampledStats struct {
	calls  int
	err    error
	depths []workqueue.Depth
}

func (s *sampledStats) Depths(context.Context) ([]workqueue.Depth, error) {
	s.calls++
	return s.depths, s.err
}

func TestQueueAdmissionFailedRefresh(t *testing.T) {
	clk := clock.NewFake(time.Unix(1000, 0))
	stats := &sampledStats{depths: interactiveWait("busy", time.Minute)}
	a := &service.QueueAdmission{Stats: stats, MaxWait: time.Second, Clock: clk}
	check := func(line string, want error) {
		t.Helper()
		if err := a.Admit(t.Context(), line); !errors.Is(err, want) {
			t.Fatalf("line %s: %v, want %v", line, err, want)
		}
	}
	check("busy", service.ErrOverloaded)
	clk.Advance(3 * time.Second)
	stats.err = errors.New("statistics unavailable")
	for range 10 {
		check("busy", service.ErrOverloaded)
		check("quiet", nil)
	}
	if stats.calls != 2 {
		t.Fatalf("failed refresh repeated %d times", stats.calls-1)
	}
	clk.Advance(3 * time.Second)
	stats.err, stats.depths = nil, nil
	check("busy", nil)
}

func TestAdmissionFullRetryAndSteer(t *testing.T) {
	ctx := t.Context()
	s, clk, sid := scheduleService(t, "UTC")
	s.MaxReadyPerClass = 1
	var first *service.SubmitResult
	// 交错两次同 ID 提交，后一次在队列检查时才发现第一次已经写入。
	s.Store.Waking = &hookedWaking{WakingLog: s.Store.Waking, before: func() {
		var err error
		first, err = s.SubmitWithID(ctx, sid, "same", model.TextBlocks("first"))
		if err != nil {
			t.Fatal(err)
		}
	}}
	retry, err := s.SubmitWithID(ctx, sid, "same", model.TextBlocks("first"))
	if err != nil || !retry.Duplicate || retry.ExecID != first.ExecID {
		t.Fatalf("retry = %+v, %v", retry, err)
	}
	steer, err := s.SubmitWithID(ctx, sid, "more", model.TextBlocks("steer"))
	if err != nil || !steer.Steered || steer.ExecID != first.ExecID {
		t.Fatalf("steer = %+v, %v", steer, err)
	}
	other, err := s.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u2", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	var busy *service.OverloadedError
	if res, err := s.SubmitWithID(ctx, other, "later", model.TextBlocks("new")); res != nil || !errors.As(err, &busy) || !busy.RetryAt.After(clk.Now()) {
		t.Fatalf("new = %+v, %v", res, err)
	}
	if res, err := s.SubmitDelegated(ctx, other, "later", model.TextBlocks("child"), nil); err != nil || res.Duplicate || res.Steered {
		t.Fatalf("child = %+v, %v", res, err)
	}
	if err := s.Interrupt(ctx, sid, first.ExecID); err != nil {
		t.Fatal(err)
	}
}

func TestAdmissionRejectsRedoWithoutSuperseding(t *testing.T) {
	s, sid, original := redoFixture(t)
	s.MaxReadyPerClass = 1
	if res, err := s.Redo(t.Context(), sid, "retry", original); res != nil || !errors.Is(err, service.ErrOverloaded) {
		t.Fatalf("redo = %+v, %v", res, err)
	}
	st, err := s.Load(t.Context(), sid)
	if err != nil || st.Active() != nil || st.SupersededExecs[original] {
		t.Fatalf("rejected redo changed original: %v", err)
	}
}

func TestUserAdmissionUsesSessionOwner(t *testing.T) {
	ctx := t.Context()
	s, clk, sid := scheduleService(t, "UTC")
	s.MaxActivePerUser = 1
	submit := func(id string) (*service.SubmitResult, error) {
		return s.SubmitWithID(ctx, id, "first", model.TextBlocks("first"))
	}
	if res, err := submit(sid); err == nil || res != nil || errors.Is(err, service.ErrOverloaded) {
		t.Fatalf("missing key: %+v, %v", res, err)
	}
	s.SessionKeySecret = make([]byte, 32)
	first, err := submit(sid)
	if err != nil || first.Duplicate || first.Steered {
		t.Fatalf("first: %+v, %v", first, err)
	}
	retry, err := submit(sid)
	if err != nil || !retry.Duplicate || retry.ExecID != first.ExecID {
		t.Fatalf("duplicate: %+v, %v", retry, err)
	}
	if res, err := s.Submit(ctx, sid, model.TextBlocks("steer")); err != nil || !res.Steered {
		t.Fatalf("steer: %+v, %v", res, err)
	}
	create := func(user string) string {
		t.Helper()
		id, err := s.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: user, TargetID: "a"})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	other := create("u")
	var busy *service.OverloadedError
	if res, err := submit(other); res != nil || !errors.As(err, &busy) || !busy.RetryAt.After(clk.Now()) {
		t.Fatalf("same owner: %+v, %v", res, err)
	}
	if res, err := submit(create("u2")); err != nil || res.Duplicate || res.Steered {
		t.Fatalf("different owner: %+v, %v", res, err)
	}
	if res, err := s.SubmitDelegated(ctx, other, "first", model.TextBlocks("child"), nil); err != nil || res.Duplicate || res.Steered {
		t.Fatalf("delegated: %+v, %v", res, err)
	}
}

func TestUserAdmissionRejectsRedoWithoutSuperseding(t *testing.T) {
	ctx := t.Context()
	s, sid, original := redoFixture(t)
	s.MaxActivePerUser, s.SessionKeySecret = 1, make([]byte, 32)
	other, err := s.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Submit(ctx, other, model.TextBlocks("first")); err != nil {
		t.Fatal(err)
	}
	if res, err := s.Redo(ctx, sid, "retry", original); res != nil || !errors.Is(err, service.ErrOverloaded) {
		t.Fatalf("redo = %+v, %v", res, err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil || st.Active() != nil || st.SupersededExecs[original] {
		t.Fatalf("rejected redo changed original: %v", err)
	}
}
