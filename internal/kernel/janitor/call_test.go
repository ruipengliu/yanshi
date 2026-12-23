package janitor_test

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestRecoverCallWithoutClient(t *testing.T) {
	for _, checkpoint := range []bool{false, true} {
		name := "after_start"
		if checkpoint {
			name = "before_final"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			e := newEnv(t)
			svc := e.core.Service
			sid := e.session(t, "day")
			start, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: "call", DeviceID: "phone"})
			if err != nil {
				t.Fatal(err)
			}
			var generation uint64
			if checkpoint {
				generation = 2
				fact := &v2.StreamEvidenceRecorded{StreamId: start.MeterID, TerminalId: "phone",
					Generation: generation, EvidenceVersion: 1, SampleRateHz: 24000,
					PlaybackCapability: v2.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED, PlayedThrough: proto.Uint64(3)}
				if err := e.core.Store.Commit(ctx, start.State, &v2.Event{Payload: &v2.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: fact}}); err != nil {
					t.Fatal(err)
				}
			}
			j := e.core.Janitor("j", sandbox.NewFake(), nil, 0)
			e.clk.Advance(presence.TTL - time.Millisecond)
			if err := j.Sweep(ctx); err != nil {
				t.Fatal(err)
			}
			st, err := svc.Load(ctx, sid)
			if err != nil || st.ActiveCall == nil {
				t.Fatalf("租约未到期时的投影 = %v，错误 = %v", st, err)
			}
			e.clk.Advance(time.Millisecond)
			for range 2 {
				if err := j.Sweep(ctx); err != nil {
					t.Fatal(err)
				}
			}
			events, err := eventlog.ReadAll(ctx, e.stors.Log, sid, 0)
			if err != nil {
				t.Fatal(err)
			}
			f, end := events[len(events)-2].GetStreamEvidenceRecorded(), events[len(events)-1].GetCallEnded()
			if end.GetReason() != service.CallEndGatewayLost || f.GetEndReason() != end.GetReason() ||
				!f.GetUpperUnknown() || f.GetGeneration() != generation || f.PossiblyPlayedThrough != nil ||
				checkpoint && f.GetPlayedThrough() != 3 || !checkpoint && f.PlayedThrough != nil {
				t.Fatalf("崩溃结清证据 = %v，结束 = %v", f, end)
			}
			st, err = svc.Load(ctx, sid)
			if err != nil || st.ActiveCall != nil {
				t.Fatalf("恢复后的投影 = %v，错误 = %v", st, err)
			}
			restored, err := session.FromSnapshot(st.Snapshot())
			if err != nil || !proto.Equal(st.Snapshot(), restored.Snapshot()) {
				t.Fatalf("恢复后的快照不等价，错误 = %v", err)
			}
		})
	}
}

func TestDeletedCallLeaseCannotReturn(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	svc := e.core.Service
	sid := e.session(t, "day")
	start, err := svc.StartCall(ctx, service.StartCallRequest{SessionID: sid, CallID: "call", DeviceID: "phone"})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Delete(ctx, sid, "end_user", ""); err != nil {
		t.Fatal(err)
	}
	e.clk.Advance(presence.TTL)
	j := e.core.Janitor("j", sandbox.NewFake(), nil, 0)
	drain(t, j)
	if err := j.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if renewed, err := svc.RenewCall(ctx, sid, start.MeterID); err != nil || renewed {
		t.Fatalf("删除后的续约 = %t，错误 = %v", renewed, err)
	}
	if _, err := svc.Load(ctx, sid); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("删除后加载错误 = %v", err)
	}
	if rows, _, err := e.stors.Presence.List(ctx, sid, time.Time{}); err != nil || len(rows) != 0 {
		t.Fatalf("删除后的在场记录 = %v，错误 = %v", rows, err)
	}
}
