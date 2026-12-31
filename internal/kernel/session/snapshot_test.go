package session_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshottest"
)

func TestMemSnapshots(t *testing.T) {
	snapshottest.Run(t, func(*testing.T) session.Snapshots { return session.NewMemSnapshots() })
}

func TestMemHeadRepair(t *testing.T) {
	snaps := session.NewMemSnapshots()
	snapshottest.RunHeadRepair(t, memlog.New(), snaps, func(_ *testing.T, id string) { snaps.CorruptSnapshot(id) })
}

type failingSnapshotDeletions struct {
	lifecycle.Deletions
	err error
}

func (d failingSnapshotDeletions) Get(context.Context, string) (*lifecycle.Tombstone, error) {
	return nil, d.err
}

func TestMemSnapshotsRejectFailedDeletionCheck(t *testing.T) {
	want := errors.New("tombstone lookup failed")
	s := session.NewMemSnapshotsWithDeletions(failingSnapshotDeletions{err: want})
	const id = "ses_v1_000_000_s1"
	if err := s.Put(t.Context(), &v1.SessionSnapshot{SessionId: id, Seq: 1}); !errors.Is(err, want) {
		t.Fatalf("Put = %v, want %v", err, want)
	}
	if s.Has(id) {
		t.Fatal("snapshot stored after failed tombstone lookup")
	}
}

// richLog 覆盖纯 v2 核心事件类型，供快照与信封测试共用；末尾以 SessionClosed 收尾。
func richLog() []*v1.Event {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	n := 0
	ev := func(p any) *v1.Event {
		n++
		e := &v1.Event{SessionId: "s", Seq: uint64(n), Time: timestamppb.New(t0.Add(time.Duration(n) * time.Second))}
		switch x := p.(type) {
		case *v1.SessionCreated:
			e.Payload = &v1.Event_SessionCreated{SessionCreated: x}
		case *v1.TargetSwitched:
			e.Payload = &v1.Event_TargetSwitched{TargetSwitched: x}
		case *v1.InputAccepted:
			e.Payload = &v1.Event_InputAccepted{InputAccepted: x}
		case *v1.ExecutionStarted:
			e.Payload = &v1.Event_ExecutionStarted{ExecutionStarted: x}
		case *v1.ProposalAccepted:
			e.Payload = &v1.Event_ProposalAccepted{ProposalAccepted: x}
		case *v1.ExecutionSuspended:
			e.Payload = &v1.Event_ExecutionSuspended{ExecutionSuspended: x}
		case *v1.ExecutionInterrupted:
			e.Payload = &v1.Event_ExecutionInterrupted{ExecutionInterrupted: x}
		case *v1.EffectDispatched:
			e.Payload = &v1.Event_EffectDispatched{EffectDispatched: x}
		case *v1.EffectEvidenceRecorded:
			e.Payload = &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: x}
		case *v1.ApprovalRequested:
			e.Payload = &v1.Event_ApprovalRequested{ApprovalRequested: x}
		case *v1.ApprovalDecided:
			e.Payload = &v1.Event_ApprovalDecided{ApprovalDecided: x}
		case *v1.OutputDelivered:
			e.Payload = &v1.Event_OutputDelivered{OutputDelivered: x}
		case *v1.OutputBlocked:
			e.Payload = &v1.Event_OutputBlocked{OutputBlocked: x}
		case *v1.InteractionOpened:
			e.Payload = &v1.Event_InteractionOpened{InteractionOpened: x}
		case *v1.InteractionResponded:
			e.Payload = &v1.Event_InteractionResponded{InteractionResponded: x}
		case *v1.SessionClosed:
			e.Payload = &v1.Event_SessionClosed{SessionClosed: x}
		default:
			panic("unhandled payload type in richLog")
		}
		return e
	}
	return []*v1.Event{
		ev(&v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "t1", Version: "v1"}}),
		ev(&v1.InputAccepted{ExecId: "r1", InputId: "in1", Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}}}}),
		ev(&v1.ExecutionStarted{ExecId: "r1", BizVersion: "v1", ExecEpoch: 1}),
		ev(&v1.ProposalAccepted{ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 2, EffectIds: []string{"e1"},
			ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, WaitEffectIds: []string{"e1"}}),
		ev(&v1.ApprovalRequested{ExecId: "r1", ExecEpoch: 1, EffectId: "e1", Summary: "approve", Deadline: timestamppb.New(t0.Add(time.Minute))}),
		ev(&v1.ApprovalDecided{ExecId: "r1", EffectId: "e1", Approved: true, By: "u"}),
		ev(&v1.EffectDispatched{EffectId: "e1", AdapterId: "node", CapabilityVersion: "v1", Recipient: "n1"}),
		ev(&v1.EffectEvidenceRecorded{EffectId: "e1", FactId: "f1", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED}),
		ev(&v1.InteractionOpened{ExecId: "r1", InteractionId: "i1", Version: 1}),
		ev(&v1.InteractionResponded{InteractionId: "i1", ResponseId: "resp1", Version: 1}),
		ev(&v1.TargetSwitched{From: &v1.TargetRef{TargetId: "t1", Version: "v1"}, To: &v1.TargetRef{TargetId: "t1", Version: "v2"}}),
		ev(&v1.OutputDelivered{ExecId: "r1", ProposalId: "p1", EffectId: "e1", ParamsJson: []byte(`{"text":"ok"}`)}),
		ev(&v1.ExecutionSuspended{ExecId: "r1", ExecEpoch: 1, Reason: "wait", Until: timestamppb.New(t0.Add(time.Minute))}),
		ev(&v1.ExecutionInterrupted{ExecId: "r1", By: "user"}),
		ev(&v1.SessionClosed{By: "user"}),
	}
}

func TestSnapshotAtEveryPositionMatchesReplay(t *testing.T) {
	events := richLog()
	for i := 1; i <= len(events); i++ {
		prefix := events[:i]
		st, err := session.Reduce(prefix)
		if err != nil {
			t.Fatalf("reduce prefix %d: %v", i, err)
		}
		snap := st.Snapshot()
		if snap == nil || snap.GetVersion() != session.ProjectionVersion {
			t.Fatalf("prefix %d: bad snapshot version %v", i, snap.GetVersion())
		}
		raw, err := proto.Marshal(snap)
		if err != nil {
			t.Fatal(err)
		}
		var copySnap v1.SessionSnapshot
		if err := proto.Unmarshal(raw, &copySnap); err != nil {
			t.Fatal(err)
		}
		restored, err := session.FromSnapshot(&copySnap)
		if err != nil || !session.Equal(st, restored) {
			t.Fatalf("prefix %d: snapshot mismatch: %v", i, err)
		}
	}
}

func TestSnapshotIgnoredAfterLogDeleted(t *testing.T) {
	ctx := context.Background()
	log := memlog.New()
	snaps := session.NewMemSnapshots()
	store := &session.Store{Log: log, Snapshots: snaps, SnapshotEvery: 1}
	st, err := session.Reduce(richLog()[:2])
	if err != nil {
		t.Fatal(err)
	}
	if err := snaps.Put(ctx, st.Snapshot()); err != nil {
		t.Fatal(err)
	}
	loaded, err := store.Load(ctx, "s")
	if err != nil || loaded.Seq != 0 || loaded.Created != nil {
		t.Fatalf("expected empty state after log missing, got seq=%d err=%v", loaded.Seq, err)
	}
}

func TestRestoredEffectDisclosuresDoNotShareMap(t *testing.T) {
	st, err := session.Reduce(richLog()[:4])
	if err != nil {
		t.Fatal(err)
	}
	snap := st.Snapshot()
	snap.EffectDisclosures = map[string][]byte{"e1": []byte(`{"ok":true}`)}
	restored, err := session.FromSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	snap.EffectDisclosures["e1"][0] = 'X'
	restored.Snapshot().EffectDisclosures["e1"][0] = 'Y'
	data, err := restored.EffectDisclosure(t.Context(), nil, "e1")
	if err != nil || string(data) != `{"ok":true}` {
		t.Fatal("snapshot restore shared EffectDisclosures backing bytes")
	}
}
