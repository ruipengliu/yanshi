package runtime_test

import (
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func rtTextBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

func scheduleWorld(t *testing.T) (*wiring.Kernel, *runtime.Worker, *clock.Fake, string) {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 4, 1, 9, 0, 0, 0, time.UTC))
	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl", ID: "t", Version: "1", Default: true,
		Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock: clk, IDs: ids.Sequential, Targets: reg,
	})
	sid, err := k.Service.Create(t.Context(), service.CreateRequest{
		BusinessLine: "bl", EndUser: "u", TargetID: "t",
	})
	if err != nil {
		t.Fatal(err)
	}
	w := runtime.New(k.WorkerConfig("w", workqueue.Pool{}, nil))
	return k, w, clk, sid
}

func TestWorkerScheduleParkAndFire(t *testing.T) {
	ctx := t.Context()
	k, w, clk, sid := scheduleWorld(t)
	due := clk.Now().Add(time.Hour)
	if _, err := k.Service.CreateSchedule(ctx, sid, service.CreateScheduleRequest{
		ScheduleID: "one", Input: rtTextBlocks("提醒"),
		DueAt: due, By: "service",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if !k.Stores.Queue.(*memqueue.Queue).Has(sid) {
		t.Fatal("future schedule left queue")
	}
	clk.Advance(time.Hour - time.Second)
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if st, err := k.Service.Load(ctx, sid); err != nil || st.Active() != nil {
		t.Fatalf("schedule fired early: %+v, %v", st, err)
	}
	clk.Advance(time.Second)
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := k.Service.Load(ctx, sid)
	if err != nil || st.Active() == nil {
		t.Fatalf("due schedule did not create active execution: %+v, %v", st, err)
	}
}

func TestWorkerScheduleWaitsForActiveExecution(t *testing.T) {
	ctx := t.Context()
	k, w, clk, sid := scheduleWorld(t)
	due := clk.Now().Add(time.Second)
	if _, err := k.Service.CreateSchedule(ctx, sid, service.CreateScheduleRequest{
		ScheduleID: "one", Input: rtTextBlocks("提醒"),
		DueAt: due, By: "service",
	}); err != nil {
		t.Fatal(err)
	}
	sub, err := k.Service.Submit(ctx, sid, rtTextBlocks("active"))
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := k.Service.Load(ctx, sid)
	if err != nil || st.Active() == nil || st.Active().ExecID != sub.ExecID {
		t.Fatalf("due schedule preempted active execution: %+v, %v", st.Active(), err)
	}
}
