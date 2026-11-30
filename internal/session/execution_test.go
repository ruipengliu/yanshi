package session_test

import (
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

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
			start, accepted := p0Events()[0], p0Events()[1]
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
			exec := restored.Executions["exec"]
			if exec.Status != tc.status || exec.ControlKind != tc.kind || exec.FailureCode != p.GetFailureCode() || !slices.Equal(exec.WaitEffectIDs, p.GetWaitEffectIds()) {
				t.Fatalf("recovered execution = %+v", exec)
			}
			takeover := proto.CloneOf(start)
			takeover.GetExecutionStarted().ExecEpoch = 2
			if err := applyNext(restored, takeover); (err == nil) != exec.Active {
				t.Fatalf("takeover = %v, active = %v", err, exec.Active)
			}
			exec = restored.Executions["exec"]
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
				for _, e := range []*v1.Event{p0Events()[2], p0Events()[4]} {
					if err := applyNext(restored, e); err != nil {
						t.Fatal(err)
					}
				}
				if ready, park := exec.ReadyToResume(restored, at); !ready || !park.IsZero() {
					t.Fatal("settled effect did not resume execution")
				}
			}
			if err := applyNext(restored, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}); err != nil {
				t.Fatal(err)
			}
			closed := restored.Executions["exec"]
			want := tc.status
			if exec.Active {
				want = session.ExecutionClosed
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
			if err := applyNext(st, p0Events()[0]); err != nil {
				t.Fatal(err)
			}
			p := p0Events()[1].GetProposalAccepted()
			p.ControlKind, p.EffectIds, p.WaitEffectIds, p.ResumeAt = control.ControlKind, control.EffectIds, control.WaitEffectIds, control.ResumeAt
			before := st.Snapshot()
			if err := applyNext(st, &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: p}}); err == nil || !proto.Equal(before, st.Snapshot()) {
				t.Fatalf("invalid control changed projection: %v", err)
			}
		})
	}
}
