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

func scheduleProjection(t *testing.T) (*session.Store, *session.State, *v1.ScheduleCreated, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC))
	store := &session.Store{Log: memstore.New(memstore.Options{}).CoreStores().Log, Clock: clk, IDs: ids.Sequential("s")}
	st := &session.State{SessionID: "ses_v1_s"}
	if err := store.Commit(context.Background(), st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "t", Version: "v1"}}}}); err != nil {
		t.Fatal(err)
	}
	m := &v1.ScheduleCreated{ScheduleId: "one", Input: textBlocks("提醒"), DueAt: timestamppb.New(clk.Now().Add(time.Hour)), By: "service"}
	return store, st, m, clk
}

func TestScheduleDeclarationProjection(t *testing.T) {
	mutations := map[string]func(*v1.ScheduleCreated){
		"empty id":   func(m *v1.ScheduleCreated) { m.ScheduleId = "" },
		"newline id": func(m *v1.ScheduleCreated) { m.ScheduleId = "one\nuser" },
		"no text":    func(m *v1.ScheduleCreated) { m.Input = nil },
		"media": func(m *v1.ScheduleCreated) {
			m.Input = []*v1.ContentBlock{{Kind: &v1.ContentBlock_Media{Media: &v1.Media{}}}}
		},
		"no due": func(m *v1.ScheduleCreated) { m.DueAt = nil },
		"by":     func(m *v1.ScheduleCreated) { m.By = "token" },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			store, st, m, _ := scheduleProjection(t)
			mutate(m)
			if err := store.Commit(context.Background(), st, &v1.Event{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: m}}); err == nil {
				t.Fatal("invalid declaration accepted")
			}
			if st.Seq != 1 {
				t.Fatal("failed Apply mutated state")
			}
		})
	}
	store, st, m, _ := scheduleProjection(t)
	e := &v1.Event{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: m}}
	if err := store.Commit(context.Background(), st, e); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(context.Background(), st, e); err == nil {
		t.Fatal("duplicate accepted")
	}
	for i := 1; i < session.MaxSchedules; i++ {
		c := proto.Clone(m).(*v1.ScheduleCreated)
		c.ScheduleId = fmt.Sprint(i)
		if err := store.Commit(context.Background(), st, &v1.Event{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: c}}); err != nil {
			t.Fatal(err)
		}
	}
	c := proto.Clone(m).(*v1.ScheduleCreated)
	c.ScheduleId = "overflow"
	if err := store.Commit(context.Background(), st, &v1.Event{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: c}}); err == nil {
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

func TestSchedulePairValidation(t *testing.T) {
	for _, kind := range []string{"valid", "unpaired fire", "unpaired mark", "wrong input", "wrong input id", "wrong due", "wrong run", "active", "replay"} {
		t.Run(kind, func(t *testing.T) {
			store, st, m, clk := scheduleProjection(t)
			ctx := context.Background()
			if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: m}}); err != nil {
				t.Fatal(err)
			}
			clk.Advance(time.Hour)
			f := &v1.ScheduleFired{ScheduleId: "one", DueAt: m.DueAt, ExecId: "r"}
			r := &v1.InputAccepted{ExecId: "r", Input: m.Input, InputId: session.ScheduleInputID("one", clk.Now()), Schedule: &v1.ScheduleMark{ScheduleId: "one", DueAt: m.DueAt}}
			events := []*v1.Event{{Payload: &v1.Event_ScheduleFired{ScheduleFired: f}}, {Payload: &v1.Event_InputAccepted{InputAccepted: r}}}
			switch kind {
			case "unpaired fire":
				events = events[:1]
			case "unpaired mark":
				events = events[1:]
			case "wrong input":
				r.Input = textBlocks("伪造")
			case "wrong input id":
				r.InputId = "client"
			case "wrong due":
				f.DueAt = timestamppb.New(clk.Now().Add(-time.Second))
			case "wrong run":
				r.ExecId = "other"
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
				t.Fatal("invalid pair accepted")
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
		if err := store.Commit(context.Background(), st, &v1.Event{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: m}}); err == nil {
			t.Fatal("created schedule in child or closed Session")
		}
	}
}

func TestScheduleSnapshotRejectsPendingPairAndPreservesCancellation(t *testing.T) {
	store, st, m, clk := scheduleProjection(t)
	ctx := context.Background()
	if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: m}}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	f := &v1.Event{SessionId: st.SessionID, Seq: st.Seq + 1, Time: timestamppb.New(clk.Now()), Payload: &v1.Event_ScheduleFired{ScheduleFired: &v1.ScheduleFired{ScheduleId: "one", DueAt: m.DueAt, ExecId: "r"}}}
	prefix := st.Clone()
	if err := prefix.Apply(f); err != nil {
		t.Fatal(err)
	}
	if prefix.Snapshot() != nil {
		t.Fatal("snapshot accepted an unpaired Fired")
	}
	if session.Equal(prefix, prefix) {
		t.Fatal("invalid snapshots compared equal")
	}
	if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ScheduleCancelled{ScheduleCancelled: &v1.ScheduleCancelled{ScheduleId: "one", By: "end_user"}}}); err != nil {
		t.Fatal(err)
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
	if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: m}}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(90 * time.Minute)
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_ScheduleFired{ScheduleFired: &v1.ScheduleFired{ScheduleId: "one", DueAt: m.DueAt, ExecId: "r"}}},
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
	if _, err := session.Reduce(events[:len(events)-1]); err == nil {
		t.Fatal("complete log accepted a dangling Fired")
	}
}
