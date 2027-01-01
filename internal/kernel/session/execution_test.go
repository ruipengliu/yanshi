package session_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestExecutionTakeoverAndSnapshot(t *testing.T) {
	_, st, _, _ := scheduleProjection(t)
	start, accepted := sampleContractEvents()[0], sampleContractEvents()[1]
	accepted.GetProposalAccepted().ConsumedSeq = st.Seq
	accepted.GetProposalAccepted().BizStateVersion = "state-v1"
	accepted.GetProposalAccepted().EffectIds = []string{"effect"}
	mustApply := func(st *session.State, event *v1.Event) {
		t.Helper()
		if err := applyNext(st, event); err != nil {
			t.Fatal(err)
		}
	}
	mustApply(st, start)
	mustApply(st, accepted)
	clone := st.Clone()
	takeover := proto.CloneOf(start)
	takeover.GetExecutionStarted().ExecEpoch = 2
	mustApply(clone, takeover)
	if st.Executions.Get("exec").ExecEpoch != 1 || clone.Executions.Get("exec").StateRev != 1 ||
		clone.Executions.Get("exec").BizStateVersion != "state-v1" {
		t.Fatal("takeover changed earlier projection or lost recovery state")
	}
	if err := applyNext(clone, proto.CloneOf(start)); err == nil {
		t.Fatal("accepted a stale takeover")
	}

	stale := proto.CloneOf(accepted)
	stale.GetProposalAccepted().StateRev = 2
	if err := applyNext(clone, stale); err == nil {
		t.Fatal("accepted a proposal from the fenced epoch")
	}
	next := proto.CloneOf(stale)
	p := next.GetProposalAccepted()
	p.EffectIds = nil
	p.ExecEpoch, p.ExactSnapshot, p.ExactSnapshotArtifactRef = 2, nil, "artifact://example"
	mustApply(clone, next)
	dispatch := sampleContractEvents()[2]
	mustApply(clone, dispatch)
	mustApply(clone, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "exec", By: "user"}}})
	mustApply(clone, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}})
	restored, err := session.FromSnapshot(clone.Snapshot())
	if err != nil || !session.Equal(clone, restored) {
		t.Fatalf("snapshot mismatch: %v", err)
	}
	exec := restored.Executions.Get("exec")
	if exec.Active || exec.Status != session.ExecutionInterrupted || exec.ExactSnapshot != nil || exec.ExactSnapshotRef != "artifact://example" {
		t.Fatalf("unexpected recovered execution: %+v", exec)
	}
	evidence := sampleContractEvents()[4]
	unknown := proto.CloneOf(evidence)
	unknown.GetEffectEvidenceRecorded().OutcomeKnowledge = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN
	unknown.GetEffectEvidenceRecorded().FactId = "unknown"
	mustApply(restored, unknown)
	if restored.Executions.Get("exec").ExactSnapshotRef == "" {
		t.Fatal("unknown lost recovery reference")
	}
	mustApply(restored, evidence)
	if restored.Executions.Get("exec").ExactSnapshotRef != "" || !restored.EffectStates.Get("effect").Dispatched || clone.Executions.Get("exec").ExactSnapshotRef == "" {
		t.Fatal("late settlement damaged effect index or prior snapshot")
	}
	if restored.EffectStates.Get("effect").OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
		t.Fatal("late evidence did not update effect state")
	}
}

func TestUnsentEffectsRejectEvidence(t *testing.T) {
	_, st, _, _ := scheduleProjection(t)
	start, accept := sampleContractEvents()[0], sampleContractEvents()[1]
	accept.GetProposalAccepted().EffectIds = []string{"effect"}
	for _, event := range []*v1.Event{start, accept, sampleContractEvents()[3]} {
		if err := applyNext(st, event); err != nil {
			t.Fatal(err)
		}
	}
	check := func() {
		t.Helper()
		before := st.Snapshot()
		if err := applyNext(st, sampleContractEvents()[4]); err == nil || !proto.Equal(before, st.Snapshot()) {
			t.Fatalf("undispatched evidence affected projection: %v", err)
		}
	}
	check()
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "exec", By: "user"}}}); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestExecutionControlRecovery(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kind   v1.ExecutionControlKind
		status session.ExecutionStatus
	}{
		{"effects", v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, session.ExecutionWaiting},
		{"timer", v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER, session.ExecutionWaiting},
		{"done", v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE, session.ExecutionDone},
		{"fail", v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, session.ExecutionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, st, _, _ := scheduleProjection(t)
			start, accepted := sampleContractEvents()[0], sampleContractEvents()[1]
			p := accepted.GetProposalAccepted()
			p.ControlKind = tc.kind
			at := time.Unix(1700000000, 0).UTC()
			switch tc.name {
			case "effects":
				p.EffectIds, p.WaitEffectIds = []string{"effect"}, []string{"effect"}
			case "timer":
				p.ResumeAt = timestamppb.New(at)
			case "fail":
				p.FailureCode = "failed_test"
			}
			for _, e := range []*v1.Event{start, accepted} {
				if err := applyNext(st, e); err != nil {
					t.Fatal(err)
				}
			}
			snap := st.Snapshot()
			restored, err := session.FromSnapshot(snap)
			if err != nil || !session.Equal(st, restored) {
				t.Fatalf("snapshot recovery: %v", err)
			}
			exec := restored.Executions.Get("exec")
			if exec.Status != tc.status || exec.ControlKind != tc.kind || exec.FailureCode != p.GetFailureCode() || !slices.Equal(exec.WaitEffectIDs, p.GetWaitEffectIds()) {
				t.Fatalf("recovered execution = %+v", exec)
			}
			takeover := proto.CloneOf(start)
			takeover.GetExecutionStarted().ExecEpoch = 2
			if err := applyNext(restored, takeover); (err == nil) != exec.Active {
				t.Fatalf("takeover = %v, active = %v", err, exec.Active)
			}
			exec = restored.Executions.Get("exec")
			if exec.Status != tc.status || exec.ControlKind != tc.kind {
				t.Fatalf("takeover changed control: %+v", exec)
			}
			ready, park := exec.ReadyToResume(restored, at.Add(-time.Second))
			if ready || (tc.name == "timer" && !park.Equal(at)) || (tc.name != "timer" && !park.IsZero()) {
				t.Fatalf("ready = %v, park = %v", ready, park)
			}
			if tc.name == "timer" {
				if ready, park := exec.ReadyToResume(restored, at); !ready || !park.IsZero() {
					t.Fatalf("timer did not resume at deadline: %v %v", ready, park)
				}
			}
			if tc.name == "effects" {
				for _, e := range []*v1.Event{sampleContractEvents()[2], sampleContractEvents()[4]} {
					if err := applyNext(restored, e); err != nil {
						t.Fatal(err)
					}
				}
				if ready, park := exec.ReadyToResume(restored, at); !ready || !park.IsZero() {
					t.Fatal("settled effect did not resume execution")
				}
			}
			if exec.Active {
				if err := applyNext(restored, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "exec", By: "user"}}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := applyNext(restored, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}); err != nil {
				t.Fatal(err)
			}
			closed := restored.Executions.Get("exec")
			want := tc.status
			if exec.Active {
				want = session.ExecutionInterrupted
			}
			if closed.Active || closed.Status != want || closed.FailureCode != p.GetFailureCode() || len(closed.WaitEffectIDs) != 0 || !closed.ResumeAt.IsZero() {
				t.Fatalf("closed execution = %+v", closed)
			}
		})
	}
}

func TestExecutionRejectsInvalidControl(t *testing.T) {
	for name, control := range map[string]*v1.ProposalAccepted{
		"unknown":      {ControlKind: 99},
		"empty":        {ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
		"duplicate":    {ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, EffectIds: []string{"effect"}, WaitEffectIds: []string{"effect", "effect"}},
		"missing":      {ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, WaitEffectIds: []string{"unknown"}},
		"no timestamp": {ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER},
		"zero time":    {ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER, ResumeAt: timestamppb.New(time.Time{})},
	} {
		t.Run(name, func(t *testing.T) {
			_, st, _, _ := scheduleProjection(t)
			if err := applyNext(st, sampleContractEvents()[0]); err != nil {
				t.Fatal(err)
			}
			p := sampleContractEvents()[1].GetProposalAccepted()
			p.ControlKind, p.EffectIds, p.WaitEffectIds, p.ResumeAt = control.ControlKind, control.EffectIds, control.WaitEffectIds, control.ResumeAt
			before := st.Snapshot()
			if err := applyNext(st, &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: p}}); err == nil || !proto.Equal(before, st.Snapshot()) {
				t.Fatalf("invalid control changed projection: %v", err)
			}
		})
	}
}

func TestExecutionStartSeqAndSnapshot(t *testing.T) {
	_, st, _, _ := scheduleProjection(t)
	for range 3 {
		if err := applyNext(st, &v1.Event{Payload: &v1.Event_TargetSwitched{
			TargetSwitched: &v1.TargetSwitched{From: &v1.TargetRef{TargetId: "t", Version: "v1"}, To: &v1.TargetRef{TargetId: "t", Version: "v1"}},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	baseSeq := st.Seq

	// 未来 start_seq 不得写入。
	badFuture := sampleContractEvents()[0]
	badFuture.GetExecutionStarted().StartSeq = baseSeq + 2
	if err := applyNext(st, badFuture); err == nil {
		t.Fatal("accepted ExecutionStarted with future start_seq")
	}

	// start_seq = baseSeq 时，ConsumedSeq 初始化为 baseSeq - 1，保证从 start_seq（含）起扫描。
	start := sampleContractEvents()[0]
	start.GetExecutionStarted().StartSeq = baseSeq
	if err := applyNext(st, start); err != nil {
		t.Fatal(err)
	}
	exec := st.Executions.Get("exec")
	if exec.StartSeq != baseSeq || exec.ConsumedSeq != baseSeq-1 {
		t.Fatalf("start_seq/consumed_seq = %d/%d, want %d/%d", exec.StartSeq, exec.ConsumedSeq, baseSeq, baseSeq-1)
	}

	accepted := sampleContractEvents()[1]
	accepted.GetProposalAccepted().ConsumedSeq = st.Seq
	if err := applyNext(st, accepted); err != nil {
		t.Fatal(err)
	}

	restored, err := session.FromSnapshot(st.Snapshot())
	if err != nil || !session.Equal(st, restored) {
		t.Fatalf("snapshot mismatch: %v", err)
	}
	if restored.Executions.Get("exec").StartSeq != baseSeq {
		t.Fatalf("restored start_seq = %d, want %d", restored.Executions.Get("exec").StartSeq, baseSeq)
	}

	// 接管不可篡改已记录的 start_seq，且保留 ConsumedSeq。
	tampered := proto.CloneOf(start)
	tampered.GetExecutionStarted().ExecEpoch = 2
	tampered.GetExecutionStarted().StartSeq = baseSeq - 1
	if err := applyNext(restored, tampered); err == nil {
		t.Fatal("takeover changed start_seq")
	}

	takeover := proto.CloneOf(start)
	takeover.GetExecutionStarted().ExecEpoch = 2
	if err := applyNext(restored, takeover); err != nil {
		t.Fatal(err)
	}
	if restored.Executions.Get("exec").ConsumedSeq != accepted.GetProposalAccepted().GetConsumedSeq() ||
		restored.Executions.Get("exec").StartSeq != baseSeq {
		t.Fatalf("takeover altered consumed/start seq: %+v", restored.Executions.Get("exec"))
	}
}

func TestExecutionInterruptAndSnapshot(t *testing.T) {
	_, st, _, _ := scheduleProjection(t)
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_InputAccepted{
		InputAccepted: &v1.InputAccepted{ExecId: "r-int"},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: "r-int", BizVersion: "v1", ExecEpoch: 1, StartSeq: st.Seq},
	}}); err != nil {
		t.Fatal(err)
	}
	accepted := sampleContractEvents()[1]
	accepted.GetProposalAccepted().ExecId = "r-int"
	accepted.GetProposalAccepted().ConsumedSeq = st.Seq
	accepted.GetProposalAccepted().EffectIds = []string{"eff-pending"}
	accepted.GetProposalAccepted().ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
	accepted.GetProposalAccepted().WaitEffectIds = []string{"eff-pending"}
	if err := applyNext(st, accepted); err != nil {
		t.Fatal(err)
	}

	exec := st.Executions.Get("r-int")
	if !slices.Equal(exec.EffectIDs, []string{"eff-pending"}) || !slices.Equal(exec.PendingEffectIDs(st), []string{"eff-pending"}) {
		t.Fatalf("unexpected pending effects: %+v", exec)
	}

	if err := applyNext(st, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{
		ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "r-int", By: "user"},
	}}); err != nil {
		t.Fatal(err)
	}
	exec = st.Executions.Get("r-int")
	if exec.Active || exec.Status != session.ExecutionInterrupted || exec.ExecEpoch != 2 || len(exec.WaitEffectIDs) != 0 {
		t.Fatalf("unexpected interrupted execution: %+v", exec)
	}

	restored, err := session.FromSnapshot(st.Snapshot())
	if err != nil || !session.Equal(st, restored) {
		t.Fatalf("snapshot mismatch after interrupt: %v", err)
	}
	if !slices.Equal(restored.Executions.Get("r-int").EffectIDs, []string{"eff-pending"}) {
		t.Fatalf("restored EffectIDs mismatch: %v", restored.Executions.Get("r-int").EffectIDs)
	}
}

func TestTerminalExecutionPayload(t *testing.T) {
	for _, status := range []session.ExecutionStatus{session.ExecutionDone, session.ExecutionFailed, session.ExecutionInterrupted} {
		t.Run(string(status), func(t *testing.T) {
			_, st, _, _ := scheduleProjection(t)
			apply := func(e *v1.Event) {
				t.Helper()
				if err := applyNext(st, e); err != nil {
					t.Fatal(err)
				}
			}
			for i := range 32 {
				id := strings.Repeat("r", i+1)
				start, accepted := sampleContractEvents()[0], sampleContractEvents()[1]
				start.GetExecutionStarted().ExecId = id
				apply(start)
				p := accepted.GetProposalAccepted()
				p.ExecId, p.ConsumedSeq, p.ExactSnapshot = id, st.Seq, make([]byte, session.MaxExactSnapshotBytes)
				switch status {
				case session.ExecutionDone:
					p.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
					apply(accepted)
				case session.ExecutionFailed:
					p.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL
					p.FailureCode = "failed"
					apply(accepted)
				case session.ExecutionInterrupted:
					apply(accepted)
					apply(&v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: id, By: "user"}}})
				}
				if len(p.ExactSnapshot) != session.MaxExactSnapshotBytes {
					t.Fatal("event mutated")
				}
			}
			apply(&v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}})
			snap := st.Snapshot()
			if len(snap.Executions) != 32 || proto.Size(snap) > session.MaxExactSnapshotBytes {
				t.Fatalf("execution count=%d bytes=%d", len(snap.Executions), proto.Size(snap))
			}
			restored, err := session.FromSnapshot(snap)
			if err != nil || !session.Equal(st, restored) {
				t.Fatalf("round trip: %v", err)
			}
			for _, ex := range restored.Executions.All {
				if ex.Active || ex.Status != status || ex.ExactSnapshot != nil || ex.StateRev != 1 {
					t.Fatal("lost terminal index or retained payload")
				}
			}
		})
	}
}

func TestTerminalSnapshotFallbackAndDelta(t *testing.T) {
	ctx := t.Context()
	store, st, _, _ := scheduleProjection(t)
	start, p := sampleContractEvents()[0], sampleContractEvents()[1]
	start.GetExecutionStarted().CallBudget = &v1.ExecutionCallBudget{Version: 1, Limit: proto.Int64(1)}
	p.GetProposalAccepted().EffectIds = []string{"effect"}
	if err := store.Commit(ctx, st, start, p, sampleContractEvents()[2],
		&v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "exec", By: "user"}}},
		&v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}); err != nil {
		t.Fatal(err)
	}
	prefix := st.Snapshot()
	if len(prefix.Executions[0].ExactSnapshot) == 0 {
		t.Fatal("pending snapshot lost")
	}
	if err := store.Commit(ctx, st, sampleContractEvents()[4]); err != nil {
		t.Fatal(err)
	}
	for _, old := range []bool{true, false} {
		snap := proto.CloneOf(prefix)
		if old {
			snap.Version--
			snap.Executions[0].CallBudget = nil
			snap.Executions[0].StateRev = 99
		}
		store.Snapshots = memstore.New(memstore.Options{}).CoreStores().Snapshots
		if err := store.Snapshots.Put(ctx, snap); err != nil {
			t.Fatal(err)
		}
		loaded, err := store.Load(ctx, st.SessionID)
		if err != nil || !session.Equal(st, loaded) || loaded.Executions.Get("exec").ExactSnapshot != nil || loaded.Executions.Get("exec").CallBudget.GetLimit() != 1 {
			t.Fatalf("old=%t delta differs: %v", old, err)
		}
	}
}
