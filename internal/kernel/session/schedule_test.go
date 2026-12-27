package session_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func scheduleProjection(t *testing.T) (*session.Store, *session.State, *v2.ScheduleCreated, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC))
	store := &session.Store{Log: memlog.New(), Clock: clk, IDs: ids.Sequential("s")}
	st := &session.State{SessionID: "ses_v1_000_000_s"}
	if err := store.Commit(context.Background(), st, &v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: "u", TimeZone: "UTC", Target: &v2.TargetRef{TargetId: "t", Version: "v1"}}}}); err != nil {
		t.Fatal(err)
	}
	m := &v2.ScheduleCreated{ScheduleId: "one", Input: model.TextBlocks("提醒"), TimeZone: "UTC", At: "2026-10-28T01:00:00", Start: timestamppb.New(clk.Now()), NextDue: timestamppb.New(clk.Now().Add(time.Hour)), By: "service"}
	return store, st, m, clk
}

func TestScheduleDeclarationProjection(t *testing.T) {
	mutations := map[string]func(*v2.ScheduleCreated){
		"empty id":   func(m *v2.ScheduleCreated) { m.ScheduleId = "" },
		"newline id": func(m *v2.ScheduleCreated) { m.ScheduleId = "one\nuser" },
		"no text":    func(m *v2.ScheduleCreated) { m.Input = nil },
		"media": func(m *v2.ScheduleCreated) {
			m.Input = []*v2.ContentBlock{{Kind: &v2.ContentBlock_Media{Media: &v2.Media{}}}}
		},
		"zone":     func(m *v2.ScheduleCreated) { m.TimeZone = "" },
		"spec":     func(m *v2.ScheduleCreated) { m.Rrule = "FREQ=DAILY" },
		"no start": func(m *v2.ScheduleCreated) { m.Start = nil },
		"next":     func(m *v2.ScheduleCreated) { m.NextDue = m.Start },
		"by":       func(m *v2.ScheduleCreated) { m.By = "token" },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			store, st, m, _ := scheduleProjection(t)
			mutate(m)
			if err := store.Commit(context.Background(), st, &v2.Event{Payload: &v2.Event_ScheduleCreated{ScheduleCreated: m}}); err == nil {
				t.Fatal("invalid declaration accepted")
			}
			if st.Seq != 1 {
				t.Fatal("failed Apply mutated state")
			}
		})
	}
	store, st, m, _ := scheduleProjection(t)
	e := &v2.Event{Payload: &v2.Event_ScheduleCreated{ScheduleCreated: m}}
	if err := store.Commit(context.Background(), st, e); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(context.Background(), st, e); err == nil {
		t.Fatal("duplicate accepted")
	}
	for i := 1; i < session.MaxSchedules; i++ {
		c := proto.Clone(m).(*v2.ScheduleCreated)
		c.ScheduleId = fmt.Sprint(i)
		if err := store.Commit(context.Background(), st, &v2.Event{Payload: &v2.Event_ScheduleCreated{ScheduleCreated: c}}); err != nil {
			t.Fatal(err)
		}
	}
	c := proto.Clone(m).(*v2.ScheduleCreated)
	c.ScheduleId = "overflow"
	if err := store.Commit(context.Background(), st, &v2.Event{Payload: &v2.Event_ScheduleCreated{ScheduleCreated: c}}); err == nil {
		t.Fatal("limit accepted")
	}
	restored, err := session.FromSnapshot(st.Snapshot())
	if err != nil || !session.Equal(st, restored) {
		t.Fatalf("snapshot: %v", err)
	}
}

// 用已有格式的 ID 守住重放与重试，时区只影响时间的表示。
func TestScheduleInputIDNaming(t *testing.T) {
	due := time.Date(2026, 10, 28, 9, 0, 0, 0, time.FixedZone("UTC+8", 8*60*60))
	const want = "schedule_c4b6d0152c5c0325e217f4fbb450c11378c77b9d7edaf41c8033fedc1fe641ff"
	if got := session.ScheduleInputID("one", due); got != want || !capname.IsScheduleInput(got) {
		t.Fatalf("schedule input ID = %q, want %q with reserved prefix", got, want)
	}
}

func TestSchedulePairValidation(t *testing.T) {
	for _, kind := range []string{"valid", "unpaired fire", "unpaired mark", "wrong input", "wrong input id", "wrong due", "wrong next", "wrong run", "from call", "active", "replay"} {
		t.Run(kind, func(t *testing.T) {
			store, st, m, clk := scheduleProjection(t)
			ctx := context.Background()
			if err := store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ScheduleCreated{ScheduleCreated: m}}); err != nil {
				t.Fatal(err)
			}
			clk.Advance(time.Hour)
			f := &v2.ScheduleFired{ScheduleId: "one", DueAt: m.NextDue, ExecId: "r"}
			r := &v2.InputAccepted{ExecId: "r", Input: m.Input, InputId: session.ScheduleInputID("one", clk.Now()), Schedule: &v2.ScheduleMark{ScheduleId: "one", DueAt: m.NextDue}}
			events := []*v2.Event{{Payload: &v2.Event_ScheduleFired{ScheduleFired: f}}, {Payload: &v2.Event_InputAccepted{InputAccepted: r}}}
			switch kind {
			case "unpaired fire":
				events = events[:1]
			case "unpaired mark":
				events = events[1:]
			case "wrong input":
				r.Input = model.TextBlocks("伪造")
			case "wrong input id":
				r.InputId = "client"
			case "wrong due":
				f.DueAt = timestamppb.New(clk.Now().Add(-time.Second))
			case "wrong next":
				f.NextDue = f.DueAt
			case "wrong run":
				r.ExecId = "other"
			case "from call":
				r.FromCall = "call"
			case "active":
				if err := store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "user"}}}); err != nil {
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

func TestScheduleSkippedValidation(t *testing.T) {
	for _, kind := range []string{"valid", "first", "last", "count", "reason", "next", "closed"} {
		t.Run(kind, func(t *testing.T) {
			store, st, m, clk := scheduleProjection(t)
			ctx := context.Background()
			m.At = ""
			m.Rrule = "FREQ=DAILY;BYHOUR=1,2,3;BYMINUTE=0"
			if err := store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ScheduleCreated{ScheduleCreated: m}}); err != nil {
				t.Fatal(err)
			}
			clk.Advance(3 * time.Hour)
			sk := &v2.ScheduleSkipped{ScheduleId: "one", FirstDue: m.NextDue, LastDue: timestamppb.New(clk.Now().Add(-time.Hour)), Count: 2, Reason: "missed", NextDue: timestamppb.New(clk.Now())}
			switch kind {
			case "first":
				sk.FirstDue = sk.LastDue
			case "last":
				sk.LastDue = timestamppb.New(sk.FirstDue.AsTime().Add(-time.Second))
			case "count":
				sk.Count = 0
			case "reason":
				sk.Reason = "quota"
			case "next":
				sk.NextDue = sk.LastDue
			case "closed":
				sk.Reason = "closed"
				sk.NextDue = nil
			}
			err := store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ScheduleSkipped{ScheduleSkipped: sk}})
			if kind == "valid" {
				if err != nil {
					t.Fatal(err)
				}
				restored, err := session.FromSnapshot(st.Snapshot())
				if err != nil || !session.Equal(st, restored) {
					t.Fatalf("skipped snapshot: %v", err)
				}
			} else if err == nil {
				t.Fatal("invalid skipped accepted")
			}
		})
	}
}

func TestScheduleCannotBeCreatedInChildOrClosedSession(t *testing.T) {
	for _, child := range []bool{true, false} {
		store, st, m, _ := scheduleProjection(t)
		if child {
			st.Created = proto.Clone(st.Created).(*v2.SessionCreated)
			st.Created.Parent = &v2.ParentRef{SessionId: "ses_v1_000_000_parent"}
		} else {
			if err := store.Commit(context.Background(), st, &v2.Event{Payload: &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{By: "service"}}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Commit(context.Background(), st, &v2.Event{Payload: &v2.Event_ScheduleCreated{ScheduleCreated: m}}); err == nil {
			t.Fatal("created schedule in child or closed Session")
		}
	}
}

func TestScheduleSnapshotRejectsPendingPairAndPreservesCancellation(t *testing.T) {
	store, st, m, clk := scheduleProjection(t)
	ctx := context.Background()
	if err := store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ScheduleCreated{ScheduleCreated: m}}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	f := &v2.Event{SessionId: st.SessionID, Seq: st.Seq + 1, Time: timestamppb.New(clk.Now()), Payload: &v2.Event_ScheduleFired{ScheduleFired: &v2.ScheduleFired{ScheduleId: "one", DueAt: m.NextDue, ExecId: "r"}}}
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
	if err := store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ScheduleCancelled{ScheduleCancelled: &v2.ScheduleCancelled{ScheduleId: "one", By: "end_user"}}}); err != nil {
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

// 历史 UTC 即使与当前规则或时区目录不同，也必须能完整重放。
func TestScheduleReplayUsesPersistedUTC(t *testing.T) {
	for _, zone := range []string{"UTC", "Retired/Zone"} {
		t.Run(zone, func(t *testing.T) {
			store, st, m, clk := scheduleProjection(t)
			ctx := context.Background()
			m.TimeZone = zone
			m.NextDue = timestamppb.New(clk.Now().Add(90 * time.Minute))
			if err := store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ScheduleCreated{ScheduleCreated: m}}); err != nil {
				t.Fatal(err)
			}
			clk.Advance(90 * time.Minute)
			if err := store.Commit(ctx, st,
				&v2.Event{Payload: &v2.Event_ScheduleFired{ScheduleFired: &v2.ScheduleFired{ScheduleId: "one", DueAt: m.NextDue, ExecId: "r"}}},
				&v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r", Input: m.Input, InputId: session.ScheduleInputID("one", clk.Now()), Schedule: &v2.ScheduleMark{ScheduleId: "one", DueAt: m.NextDue}}}}); err != nil {
				t.Fatal(err)
			}
			events, err := eventlog.ReadAll(ctx, store.Log, st.SessionID, 0)
			if err != nil {
				t.Fatal(err)
			}
			// Session 的历史时区也不能在 Apply 中重新 LoadLocation。
			events[0] = proto.Clone(events[0]).(*v2.Event)
			events[0].GetSessionCreated().TimeZone = "Retired/Zone"
			replayed, err := session.Reduce(events)
			if err != nil || replayed.Active() == nil {
				t.Fatalf("replay: %v", err)
			}
			if _, err := session.Reduce(events[:len(events)-1]); err == nil {
				t.Fatal("complete log accepted a dangling Fired")
			}
		})
	}
}
