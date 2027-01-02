package service_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

func scheduleService(t *testing.T) (*service.Service, *clock.Fake, string) {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now}).CoreStores()
	s := &service.Service{Store: &session.Store{Log: cores.Log, SessionTx: cores.SessionTx, Clock: clk, IDs: ids.Sequential("s")}, InputAcceptances: cores.InputIndex, Interactions: cores.Interactions, Targets: serviceTargets(t, "a")}
	sid, err := s.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	return s, clk, sid
}

func scheduleReq(id string) service.CreateScheduleRequest {
	return service.CreateScheduleRequest{
		ScheduleID: id,
		Input:      testTextBlocks("提醒"),
		DueAt:      time.Date(2026, 10, 28, 1, 0, 0, 0, time.UTC),
		By:         "service",
	}
}

func TestScheduleCreateListCancel(t *testing.T) {
	ctx := context.Background()
	s, clk, sid := scheduleService(t)
	req := scheduleReq("one")
	item, err := s.CreateSchedule(ctx, sid, req)
	if err != nil || !item.NextDue.Equal(req.DueAt) {
		t.Fatalf("create: %v %v", item, err)
	}
	clk.Advance(2 * time.Hour)
	if _, err := s.CreateSchedule(ctx, sid, req); err != nil {
		t.Fatalf("retry after due: %v", err)
	}
	changed := req
	changed.Input = testTextBlocks("另一个提醒")
	if _, err := s.CreateSchedule(ctx, sid, changed); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("conflict: %v", err)
	}
	items, err := s.ListSchedules(ctx, sid)
	if err != nil || len(items) != 1 {
		t.Fatalf("list %v %v", items, err)
	}
	if err := s.CancelSchedule(ctx, sid, "one", "end_user"); err != nil {
		t.Fatal(err)
	}
	if err := s.CancelSchedule(ctx, sid, "one", "end_user"); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("second cancel: %v", err)
	}
	if _, err := s.CreateSchedule(ctx, sid, req); err != nil {
		t.Fatal(err)
	}
	items, _ = s.ListSchedules(ctx, sid)
	if len(items) != 0 {
		t.Fatal("retry revived cancelled schedule")
	}
}

func TestScheduleCreationChecks(t *testing.T) {
	ctx := context.Background()
	s, _, sid := scheduleService(t)
	req := scheduleReq("one")
	if _, err := s.CreateSchedule(ctx, sid, req); err != nil {
		t.Fatal(err)
	}
	child, err := s.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a", Parent: &v1.ParentRef{SessionId: sid, ExecId: "r", EffectId: "c"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateSchedule(ctx, child, req); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("child: %v", err)
	}
	for n := 1; n < session.MaxSchedules; n++ {
		req.ScheduleID = fmt.Sprintf("s%d", n)
		if _, err := s.CreateSchedule(ctx, sid, req); err != nil {
			t.Fatal(err)
		}
	}
	req.ScheduleID = "overflow"
	if _, err := s.CreateSchedule(ctx, sid, req); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("limit: %v", err)
	}
	if err := service.CheckClientInput(testTextBlocks("提醒"), &v1.ScheduleMark{}); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("client mark: %v", err)
	}
}

type scheduleBlocker struct{}

func (scheduleBlocker) Evaluate(context.Context, spipolicy.Request, spipolicy.Decision) (spipolicy.Decision, error) {
	return spipolicy.Decision{Allow: false, Reason: "blocked"}, nil
}

func TestSchedulePolicyRejection(t *testing.T) {
	s, _, sid := scheduleService(t)
	s.Policy = &policy.Evaluator{External: scheduleBlocker{}}
	if _, err := s.CreateSchedule(context.Background(), sid, scheduleReq("one")); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("policy rejection: %v", err)
	}
	st, _ := s.Load(context.Background(), sid)
	if len(st.Schedules) != 0 {
		t.Fatal("rejected schedule persisted")
	}
}

func TestScheduleFire(t *testing.T) {
	for _, kind := range []string{"once", "closed"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			s, clk, sid := scheduleService(t)
			req := scheduleReq("one")
			if _, err := s.CreateSchedule(ctx, sid, req); err != nil {
				t.Fatal(err)
			}
			if kind == "closed" {
				if err := s.Close(ctx, sid, "service", "test"); err != nil {
					t.Fatal(err)
				}
			}
			clk.Advance(3 * time.Hour)
			st, _ := s.Load(ctx, sid)
			st, err := s.FireSchedule(ctx, st, "one")
			if err != nil {
				t.Fatal(err)
			}
			seq := st.Seq
			if next, err := s.FireSchedule(ctx, st, "one"); err != nil || next.Seq != seq {
				t.Fatalf("repeat: %v", err)
			}
			events, _ := eventlog.ReadAll(ctx, s.Store.Log, sid, 0)
			fired, cancelled := 0, 0
			for _, e := range events {
				if e.GetInputAccepted().GetSchedule() != nil {
					fired++
				}
				if e.GetEffectCancelRequested().GetKind() == v1.EffectKind_EFFECT_KIND_SCHEDULE {
					cancelled++
				}
			}
			if kind == "closed" {
				if fired != 0 || cancelled != 1 {
					t.Fatalf("closed: fired %d cancelled %d", fired, cancelled)
				}
				return
			}
			if fired != 1 || cancelled != 0 {
				t.Fatalf("once: fired %d cancelled %d", fired, cancelled)
			}
			pieces := st.Pieces()
			if len(pieces) != 1 || pieces[0].From != session.FromSchedule {
				t.Fatalf("pieces %+v", pieces)
			}
		})
	}
}

func TestScheduleWaitsForQueuedRun(t *testing.T) {
	ctx := context.Background()
	s, clk, sid := scheduleService(t)
	if _, err := s.CreateSchedule(ctx, sid, scheduleReq("one")); err != nil {
		t.Fatal(err)
	}
	res, err := s.Submit(ctx, sid, testTextBlocks("先处理"))
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	st, _ := s.Load(ctx, sid)
	seq := st.Seq
	if next, err := s.FireSchedule(ctx, st, "one"); err != nil || next.Seq != seq {
		t.Fatalf("queued run: %v", err)
	}
	if err := s.Interrupt(ctx, sid, res.ExecID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.FireSchedule(ctx, st, "one"); err != nil {
		t.Fatal(err)
	}
	// 外部中断后使用旧投影时先无操作，Worker 的下一步 Sync 再尝试。
	st, _ = s.Load(ctx, sid)
	if next, err := s.FireSchedule(ctx, st, "one"); err != nil || next.Active() == nil {
		t.Fatalf("after interrupt: %v", err)
	}
}

func TestScheduleInvalidRequests(t *testing.T) {
	ctx := context.Background()
	s, _, sid := scheduleService(t)
	for _, kind := range []string{"past", "zero", "text", "by", "id"} {
		r := scheduleReq(kind)
		switch kind {
		case "past":
			r.DueAt = time.Date(2026, 10, 27, 1, 0, 0, 0, time.UTC)
		case "zero":
			r.DueAt = time.Time{}
		case "text":
			r.Input = []*v1.ContentBlock{{Kind: &v1.ContentBlock_Media{Media: &v1.Media{}}}}
		case "by":
			r.By = "token"
		case "id":
			r.ScheduleID = "bad\nline"
		}
		if _, err := s.CreateSchedule(ctx, sid, r); !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("%s: %v", kind, err)
		}
	}
	if err := s.CancelSchedule(ctx, sid, "absent", "service"); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("absent: %v", err)
	}
	if err := s.Close(ctx, sid, "service", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateSchedule(ctx, sid, scheduleReq("closed")); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("closed: %v", err)
	}
}

func TestScheduleOptimisticConflictReconsiders(t *testing.T) {
	ctx := context.Background()
	s, clk, sid := scheduleService(t)
	if _, err := s.CreateSchedule(ctx, sid, scheduleReq("one")); err != nil {
		t.Fatal(err)
	}
	stale, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CancelSchedule(ctx, sid, "one", "end_user"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	stale, err = s.FireSchedule(ctx, stale, "one")
	if err != nil {
		t.Fatal(err)
	}
	if stale.Active() != nil || !stale.Schedules["one"].NextDue.IsZero() {
		t.Fatal("stale worker ignored cancellation")
	}
}

func TestScheduleFireAnchorsPersistedDueAt(t *testing.T) {
	ctx := context.Background()
	s, clk, sid := scheduleService(t)
	start := clk.Now()
	due := start.Add(30 * time.Minute)
	m := &v1.ScheduleDisclosure{ScheduleId: "history", Input: testTextBlocks("提醒"), DueAt: timestamppb.New(due), By: "service"}
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		EffectId: "sched:history", AdapterId: "schedule", CapabilityVersion: "1",
		Kind: v1.EffectKind_EFFECT_KIND_SCHEDULE, Disclosure: &v1.EffectDispatched_Schedule{Schedule: m},
	}}}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(2 * time.Hour)
	st, err = s.FireSchedule(ctx, st, "history")
	if err != nil {
		t.Fatal(err)
	}
	events, err := eventlog.ReadAll(ctx, s.Store.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	var fired *v1.ScheduleMark
	for _, e := range events {
		if m := e.GetInputAccepted().GetSchedule(); m != nil {
			fired = m
		}
	}
	if fired == nil || !fired.GetDueAt().AsTime().Equal(due) {
		t.Fatalf("fired: %v", fired)
	}
	if !st.Schedules["history"].NextDue.IsZero() {
		t.Fatal("one-shot schedule kept next due")
	}
}

func TestScheduleDisclosureFreezesCeilingAndRechecksPolicy(t *testing.T) {
	ctx := t.Context()
	s, clk, _ := scheduleService(t)
	allowed := false
	s.Policy = &policy.Evaluator{
		Clock: clk,
		External: preparePolicy(func(spipolicy.Request) spipolicy.Decision {
			return spipolicy.Decision{Allow: allowed}
		}),
	}
	sid, err := s.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a",
		Envelope: &v1.EventEnvelope{DataLabels: []string{"sensitivity:private", policy.UntrustedExternal}}})
	if err != nil {
		t.Fatal(err)
	}
	current := []*v1.CapabilityVersion{{CapabilityId: "read", CapabilityVersion: "1"}, {CapabilityId: "write", CapabilityVersion: "1"}}
	s.CapabilityScope = func(context.Context, *session.State) ([]*v1.CapabilityVersion, error) { return current, nil }
	req := scheduleReq("protected")
	if _, err := s.CreateSchedule(ctx, sid, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("denied policy: %v", err)
	}
	allowed = true
	req.By = "agent"
	if _, err := s.CreateSchedule(ctx, sid, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("unapproved tainted schedule: %v", err)
	}
	req.By = "end_user"
	item, err := s.CreateSchedule(ctx, sid, req)
	if err != nil || len(item.Envelope.GetCapabilityScope()) != 2 {
		t.Fatalf("creating ceiling: %v, %v", item, err)
	}
	req2 := scheduleReq("protected2")
	req2.By = "end_user"
	if _, err := s.CreateSchedule(ctx, sid, req2); err != nil {
		t.Fatalf("creating second schedule: %v", err)
	}
	current = []*v1.CapabilityVersion{{CapabilityId: "read", CapabilityVersion: "1"}, {CapabilityId: "write", CapabilityVersion: "2"},
		{CapabilityId: "new", CapabilityVersion: "1"}}
	clk.Advance(time.Hour)
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	st, err = session.FromSnapshot(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	allowed = false
	st, err = s.FireSchedule(ctx, st, "protected")
	if !errors.Is(err, policy.ErrDenied) || st.Active() != nil {
		t.Fatalf("firing revoked schedule: %v", err)
	}
	allowed = true
	st, err = s.FireSchedule(ctx, st, "protected2")
	if err != nil {
		t.Fatal(err)
	}
	fired := st.ContextFacts[len(st.ContextFacts)-1].GetEnvelope()
	scope := fired.GetCapabilityScope()
	if len(scope) != 1 || scope[0].GetCapabilityId() != "read" || !slices.Contains(fired.GetDataLabels(), policy.UntrustedExternal) ||
		fired.GetProvenance() != v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE {
		t.Fatalf("fired inherited envelope: %v", fired)
	}
}
