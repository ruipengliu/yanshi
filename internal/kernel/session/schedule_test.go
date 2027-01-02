package session_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func textBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

func scheduleEvent(m *v1.ScheduleDisclosure) *v1.Event {
	return &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		EffectId: core.ScheduleEffectID(m.GetScheduleId()), AdapterId: "schedule", CapabilityVersion: "1",
		Kind: v1.EffectKind_EFFECT_KIND_SCHEDULE, Disclosure: &v1.EffectDispatched_Schedule{Schedule: m},
	}}}
}

func scheduleProjection(t *testing.T) (*session.Store, *session.State, *v1.ScheduleDisclosure, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now}).CoreStores()
	store := &session.Store{Log: cores.Log, SessionTx: cores.SessionTx, Clock: clk, IDs: ids.Sequential("s")}
	st := &session.State{SessionID: "ses_v1_s"}
	if err := store.Commit(context.Background(), st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "t", Version: "v1"}}}}); err != nil {
		t.Fatal(err)
	}
	m := &v1.ScheduleDisclosure{ScheduleId: "one", Input: textBlocks("提醒"), DueAt: timestamppb.New(clk.Now().Add(time.Hour)), By: "service"}
	return store, st, m, clk
}

func TestScheduleDeclarationProjection(t *testing.T) {
	mutations := map[string]func(*v1.ScheduleDisclosure){
		"empty id":   func(m *v1.ScheduleDisclosure) { m.ScheduleId = "" },
		"newline id": func(m *v1.ScheduleDisclosure) { m.ScheduleId = "one\nuser" },
		"no text":    func(m *v1.ScheduleDisclosure) { m.Input = nil },
		"media": func(m *v1.ScheduleDisclosure) {
			m.Input = []*v1.ContentBlock{{Kind: &v1.ContentBlock_Media{Media: &v1.Media{}}}}
		},
		"no due": func(m *v1.ScheduleDisclosure) { m.DueAt = nil },
		"by":     func(m *v1.ScheduleDisclosure) { m.By = "token" },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			store, st, m, _ := scheduleProjection(t)
			mutate(m)
			if err := store.Commit(context.Background(), st, scheduleEvent(m)); err == nil {
				t.Fatal("invalid declaration accepted")
			}
			if st.Seq != 1 {
				t.Fatal("failed Apply mutated state")
			}
		})
	}
	store, st, m, _ := scheduleProjection(t)
	e := scheduleEvent(m)
	if err := store.Commit(context.Background(), st, e); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(context.Background(), st, e); err == nil {
		t.Fatal("duplicate accepted")
	}
	for i := 1; i < session.MaxSchedules; i++ {
		c := proto.Clone(m).(*v1.ScheduleDisclosure)
		c.ScheduleId = fmt.Sprint(i)
		if err := store.Commit(context.Background(), st, scheduleEvent(c)); err != nil {
			t.Fatal(err)
		}
	}
	c := proto.Clone(m).(*v1.ScheduleDisclosure)
	c.ScheduleId = "overflow"
	if err := store.Commit(context.Background(), st, scheduleEvent(c)); err == nil {
		t.Fatal("limit accepted")
	}
	restored, err := session.FromSnapshot(st.Snapshot())
	if err != nil || !session.Equal(st, restored) {
		t.Fatalf("snapshot: %v", err)
	}
}

func TestScheduleInputIDNaming(t *testing.T) {
	due := time.Date(2026, 10, 28, 9, 0, 0, 0, time.FixedZone("UTC+8", 8*60*60))
	const want = "schedule_c4b6d0152c5c0325e217f4fbb450c11378c77b9d7edaf41c8033fedc1fe641ff"
	if got := session.ScheduleInputID("one", due); got != want || !core.IsScheduleInput(got) {
		t.Fatalf("schedule input ID = %q, want %q with reserved prefix", got, want)
	}
}

func TestScheduleFireValidation(t *testing.T) {
	for _, kind := range []string{"valid", "unknown schedule", "wrong input", "wrong input id", "wrong due", "early", "steered", "active", "replay"} {
		t.Run(kind, func(t *testing.T) {
			store, st, m, clk := scheduleProjection(t)
			ctx := context.Background()
			if err := store.Commit(ctx, st, scheduleEvent(m)); err != nil {
				t.Fatal(err)
			}
			if kind != "early" {
				clk.Advance(time.Hour)
			}
			r := &v1.InputAccepted{ExecId: "r", Input: m.Input, InputId: session.ScheduleInputID("one", m.DueAt.AsTime()), Schedule: &v1.ScheduleMark{ScheduleId: "one", DueAt: m.DueAt}}
			events := []*v1.Event{{Payload: &v1.Event_InputAccepted{InputAccepted: r}}}
			switch kind {
			case "unknown schedule":
				r.Schedule.ScheduleId = "absent"
				r.InputId = session.ScheduleInputID("absent", m.DueAt.AsTime())
			case "wrong input":
				r.Input = textBlocks("伪造")
			case "wrong input id":
				r.InputId = "client"
			case "wrong due":
				r.Schedule.DueAt = timestamppb.New(clk.Now().Add(-time.Second))
			case "steered":
				if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r"}}}); err != nil {
					t.Fatal(err)
				}
				r.Steered = true
			case "active":
				if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "user"}}}); err != nil {
					t.Fatal(err)
				}
			}
			err := store.Commit(ctx, st, events...)
			if kind == "valid" || kind == "replay" {
				if err != nil {
					t.Fatal(err)
				}
				restored, err := session.FromSnapshot(st.Snapshot())
				if err != nil || !session.Equal(st, restored) {
					t.Fatalf("snapshot: %v", err)
				}
				if kind == "replay" {
					if err := store.Commit(ctx, st, events...); err == nil {
						t.Fatal("replay accepted")
					}
				}
			} else if err == nil {
				t.Fatal("invalid schedule firing accepted")
			}
		})
	}
}

func TestScheduleCannotBeCreatedInChildOrClosedSession(t *testing.T) {
	for _, child := range []bool{true, false} {
		store, st, m, _ := scheduleProjection(t)
		if child {
			st.Created = proto.Clone(st.Created).(*v1.SessionCreated)
			st.Created.Parent = &v1.ParentRef{SessionId: "ses_v1_parent"}
		} else {
			if err := store.Commit(context.Background(), st, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "service"}}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Commit(context.Background(), st, scheduleEvent(m)); err == nil {
			t.Fatal("created schedule in child or closed Session")
		}
	}
}

func TestScheduleSnapshotPreservesCancellation(t *testing.T) {
	store, st, m, _ := scheduleProjection(t)
	ctx := context.Background()
	if err := store.Commit(ctx, st, scheduleEvent(m)); err != nil {
		t.Fatal(err)
	}
	if tr, ok := st.EffectStates.Lookup(core.ScheduleEffectID("one")); !ok || !tr.Dispatched || tr.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
		t.Fatalf("schedule dispatch track = %+v, ok=%v", tr, ok)
	}
	if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
		EffectId: core.ScheduleEffectID("one"), By: "end_user", Reason: "cancelled", Kind: v1.EffectKind_EFFECT_KIND_SCHEDULE,
	}}}); err != nil {
		t.Fatal(err)
	}
	if tr, ok := st.EffectStates.Lookup(core.ScheduleEffectID("one")); !ok ||
		tr.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED ||
		tr.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLATION_ACKNOWLEDGED ||
		tr.OutcomeSeq != st.Seq {
		t.Fatalf("schedule cancel track = %+v, ok=%v", tr, ok)
	}
	restored, err := session.FromSnapshot(st.Snapshot())
	if err != nil || !session.Equal(st, restored) {
		t.Fatalf("cancelled snapshot: %v", err)
	}
	if len(restored.OpenSchedules()) != 0 || restored.Schedules["one"] == nil {
		t.Fatal("snapshot lost cancelled declaration")
	}
}

func TestScheduleReplayUsesPersistedUTC(t *testing.T) {
	store, st, m, clk := scheduleProjection(t)
	ctx := context.Background()
	m.DueAt = timestamppb.New(clk.Now().Add(90 * time.Minute))
	if err := store.Commit(ctx, st, scheduleEvent(m)); err != nil {
		t.Fatal(err)
	}
	clk.Advance(90 * time.Minute)
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r", Input: m.Input, InputId: session.ScheduleInputID("one", clk.Now()), Schedule: &v1.ScheduleMark{ScheduleId: "one", DueAt: m.DueAt}}}}); err != nil {
		t.Fatal(err)
	}
	events, err := eventlog.ReadAll(ctx, store.Log, st.SessionID, 0)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := session.Reduce(events)
	if err != nil || replayed.Active() == nil {
		t.Fatalf("replay: %v", err)
	}
	if tr, ok := replayed.EffectStates.Lookup(core.ScheduleEffectID("one")); !ok ||
		tr.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED ||
		tr.OutcomeSeq != replayed.Seq {
		t.Fatalf("fired schedule track = %+v, ok=%v", tr, ok)
	}
}
