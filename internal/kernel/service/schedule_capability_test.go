package service_test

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
	"github.com/ruipengliu/yanshi/internal/kernel/schedule"
)

func TestScheduleCapability(t *testing.T) {
	ctx := context.Background()
	s, clk, sid := scheduleService(t)
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	cp := s.ScheduleCapability()
	inv := capability.Invocation{SessionID: sid, CallID: "c1", State: st, Arguments: `{"action":"create","input":"给我一份周报","due_at":"2026-10-30T09:00:00Z"}`}
	if !json.Valid(cp.Spec().InputSchema) {
		t.Fatal("invalid schema")
	}
	if err := cp.(capability.Checker).Check(ctx, inv); err != nil {
		t.Fatal(err)
	}
	out, err := cp.Invoke(ctx, inv)
	if err != nil || !strings.Contains(testBlockText(out), "2026-10-30T09:00:00Z") {
		t.Fatalf("create %q %v", testBlockText(out), err)
	}
	items, err := s.ListSchedules(ctx, sid)
	if err != nil || len(items) != 1 || items[0].Created.GetBy() != "agent" {
		t.Fatalf("list %v %v", items, err)
	}
	id := items[0].Created.GetScheduleId()
	clk.Advance(4 * 24 * time.Hour)
	// 已到期后重复调用应因 due_at 在过去被拒绝（不再重复创建）。
	if _, err := cp.Invoke(ctx, inv); !errors.Is(err, schedule.ErrInvalid) {
		t.Fatalf("past due retry = %v", err)
	}
	inv.Arguments = `{"action":"list"}`
	out, err = cp.Invoke(ctx, inv)
	if err != nil || !strings.Contains(testBlockText(out), id) || !strings.Contains(testBlockText(out), "2026-10-30T09:00:00Z") {
		t.Fatalf("list %q %v", testBlockText(out), err)
	}
	inv.Arguments = `{"action":"cancel","schedule_id":"` + id + `"}`
	for range 2 {
		if _, err := cp.Invoke(ctx, inv); err != nil {
			t.Fatal(err)
		}
	}
	inv.Arguments = `{"action":"list"}`
	out, err = cp.Invoke(ctx, inv)
	if err != nil || testBlockText(out) != "no active schedules" {
		t.Fatalf("empty %q %v", testBlockText(out), err)
	}
}

func TestScheduleCapabilityInvalid(t *testing.T) {
	s, _, sid := scheduleService(t)
	st, err := s.Load(context.Background(), sid)
	if err != nil {
		t.Fatal(err)
	}
	check := s.ScheduleCapability().(capability.Checker)
	for _, args := range []string{
		`{`, `{"action":"other"}`, `{"action":"cancel"}`,
		`{"action":"create","input":"提醒"}`,
		`{"action":"create","input":"提醒","due_at":"bad"}`,
		`{"action":"create","input":"提醒","due_at":"2026-10-27T17:00:00Z"}`,
	} {
		if err := check.Check(context.Background(), capability.Invocation{State: st, Arguments: args}); !errors.Is(err, schedule.ErrInvalid) {
			t.Fatalf("%s: %v", args, err)
		}
	}
	st.Created.Parent = &v1.ParentRef{SessionId: "ses_v1_000_000_parent"}
	if err := check.Check(context.Background(), capability.Invocation{State: st, Arguments: `{"action":"create","input":"提醒","due_at":"2026-10-30T17:00:00Z"}`}); err == nil || !strings.Contains(err.Error(), "delegated sessions") {
		t.Fatalf("child %v", err)
	}
}

func TestScheduleCapabilityPolicy(t *testing.T) {
	s, _, sid := scheduleService(t)
	s.Policy = &policy.Evaluator{External: scheduleBlocker{}}
	st, err := s.Load(context.Background(), sid)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.ScheduleCapability().Invoke(context.Background(), capability.Invocation{SessionID: sid, CallID: "c", State: st, Arguments: `{"action":"create","input":"提醒","due_at":"2026-10-30T17:00:00Z"}`})
	if err == nil {
		t.Fatal("policy bypassed")
	}
	items, err := s.ListSchedules(context.Background(), sid)
	if err != nil || len(items) != 0 {
		t.Fatalf("schedules %v %v", items, err)
	}
}
