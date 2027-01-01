package wiring_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

type scheduleBlocker struct{}

func (scheduleBlocker) Evaluate(context.Context, spipolicy.Request, spipolicy.Decision) (spipolicy.Decision, error) {
	return spipolicy.Decision{Allow: false, Reason: "blocked"}, nil
}

func scheduleBlockText(blocks []*v1.ContentBlock) string {
	var b strings.Builder
	for _, blk := range blocks {
		if t := blk.GetText(); t != nil {
			b.WriteString(t.GetText())
		}
	}
	return b.String()
}

func newScheduleKernel(t *testing.T) (*wiring.Kernel, *clock.Fake, string) {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 10, 27, 18, 0, 0, 0, time.UTC))
	reg, err := target.NewRegistry(&target.Target{BusinessLine: "bl", ID: "dev", Version: "1", Default: true})
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: reg})
	sid, err := k.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	return k, clk, sid
}

func TestScheduleCapability(t *testing.T) {
	ctx := context.Background()
	k, clk, sid := newScheduleKernel(t)
	cp, ok := k.Catalog.Local.Get("schedule")
	if !ok {
		t.Fatal("schedule capability not registered")
	}
	st, err := k.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	inv := capability.Invocation{SessionID: sid, CallID: "c1", State: st, Arguments: `{"action":"create","input":"给我一份周报","due_at":"2026-10-30T09:00:00Z"}`}
	if !json.Valid(cp.Spec().InputSchema) {
		t.Fatal("invalid schema")
	}
	if err := cp.(capability.Checker).Check(ctx, inv); err != nil {
		t.Fatal(err)
	}
	out, err := cp.Invoke(ctx, inv)
	if err != nil || !strings.Contains(scheduleBlockText(out), "2026-10-30T09:00:00Z") {
		t.Fatalf("create %q %v", scheduleBlockText(out), err)
	}
	items, err := k.Service.ListSchedules(ctx, sid)
	if err != nil || len(items) != 1 || items[0].Created.GetBy() != "agent" {
		t.Fatalf("list %v %v", items, err)
	}
	id := items[0].Created.GetScheduleId()
	clk.Advance(4 * 24 * time.Hour)
	if _, err := cp.Invoke(ctx, inv); !errors.Is(err, transition.ErrScheduleInvalid) {
		t.Fatalf("past due retry = %v", err)
	}
	inv.Arguments = `{"action":"list"}`
	out, err = cp.Invoke(ctx, inv)
	if err != nil || !strings.Contains(scheduleBlockText(out), id) || !strings.Contains(scheduleBlockText(out), "2026-10-30T09:00:00Z") {
		t.Fatalf("list %q %v", scheduleBlockText(out), err)
	}
	inv.Arguments = `{"action":"cancel","schedule_id":"` + id + `"}`
	for range 2 {
		if _, err := cp.Invoke(ctx, inv); err != nil {
			t.Fatal(err)
		}
	}
	inv.Arguments = `{"action":"list"}`
	out, err = cp.Invoke(ctx, inv)
	if err != nil || scheduleBlockText(out) != "no active schedules" {
		t.Fatalf("empty %q %v", scheduleBlockText(out), err)
	}
}

func TestScheduleCapabilityInvalid(t *testing.T) {
	k, _, sid := newScheduleKernel(t)
	cp, _ := k.Catalog.Local.Get("schedule")
	st, err := k.Service.Load(context.Background(), sid)
	if err != nil {
		t.Fatal(err)
	}
	check := cp.(capability.Checker)
	for _, args := range []string{
		`{`, `{"action":"other"}`, `{"action":"cancel"}`,
		`{"action":"create","input":"提醒"}`,
		`{"action":"create","input":"提醒","due_at":"bad"}`,
		`{"action":"create","input":"提醒","due_at":"2026-10-27T17:00:00Z"}`,
	} {
		if err := check.Check(context.Background(), capability.Invocation{State: st, Arguments: args}); !errors.Is(err, transition.ErrScheduleInvalid) {
			t.Fatalf("%s: %v", args, err)
		}
	}
	st.Created.Parent = &v1.ParentRef{SessionId: "ses_v1_000_000_parent"}
	if err := check.Check(context.Background(), capability.Invocation{State: st, Arguments: `{"action":"create","input":"提醒","due_at":"2026-10-30T17:00:00Z"}`}); err == nil || !strings.Contains(err.Error(), "delegated sessions") {
		t.Fatalf("child %v", err)
	}
}

func TestScheduleCapabilityPolicy(t *testing.T) {
	k, _, sid := newScheduleKernel(t)
	cp, _ := k.Catalog.Local.Get("schedule")
	k.Service.Policy = &policy.Evaluator{External: scheduleBlocker{}}
	st, err := k.Service.Load(context.Background(), sid)
	if err != nil {
		t.Fatal(err)
	}
	_, err = cp.Invoke(context.Background(), capability.Invocation{SessionID: sid, CallID: "c", State: st, Arguments: `{"action":"create","input":"提醒","due_at":"2026-10-30T17:00:00Z"}`})
	if err == nil {
		t.Fatal("policy bypassed")
	}
	items, err := k.Service.ListSchedules(context.Background(), sid)
	if err != nil || len(items) != 0 {
		t.Fatalf("schedules %v %v", items, err)
	}
}
