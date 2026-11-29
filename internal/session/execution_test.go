package session_test

import (
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/session"
)

func TestExecutionTakeoverAndSnapshot(t *testing.T) {
	_, st, _, _ := scheduleProjection(t)
	start, accepted := p0Events()[0], p0Events()[1]
	accepted.GetProposalAccepted().ConsumedSeq = st.Seq
	accepted.GetProposalAccepted().BizStateVersion = "state-v1"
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
	if st.Executions["exec"].ExecEpoch != 1 || clone.Executions["exec"].StateRev != 1 ||
		clone.Executions["exec"].BizStateVersion != "state-v1" {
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
	p.ExecEpoch, p.ExactSnapshot, p.ExactSnapshotArtifactRef = 2, nil, "artifact://example"
	mustApply(clone, next)
	dispatch := p0Events()[2]
	mustApply(clone, dispatch)
	mustApply(clone, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}})
	restored, err := session.FromSnapshot(clone.Snapshot())
	if err != nil || !session.Equal(clone, restored) {
		t.Fatalf("snapshot mismatch: %v", err)
	}
	exec := restored.Executions["exec"]
	if exec.Active || exec.Status != session.ExecutionClosed || exec.ExactSnapshot != nil || exec.ExactSnapshotRef != "artifact://example" {
		t.Fatalf("unexpected recovered execution: %+v", exec)
	}
	evidence := p0Events()[4]
	mustApply(restored, evidence)
	if restored.EffectStates["effect"].OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
		t.Fatal("late evidence did not update effect state")
	}
}

func TestUnsentEffectsRejectEvidence(t *testing.T) {
	_, st, _, _ := scheduleProjection(t)
	start, accept := p0Events()[0], p0Events()[1]
	accept.GetProposalAccepted().EffectIds = []string{"effect"}
	for _, event := range []*v1.Event{start, accept, p0Events()[3]} {
		if err := applyNext(st, event); err != nil {
			t.Fatal(err)
		}
	}
	check := func() {
		t.Helper()
		before := st.Snapshot()
		if err := applyNext(st, p0Events()[4]); err == nil || !proto.Equal(before, st.Snapshot()) {
			t.Fatalf("undispatched evidence affected projection: %v", err)
		}
	}
	check()
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}); err != nil {
		t.Fatal(err)
	}
	check()
}
