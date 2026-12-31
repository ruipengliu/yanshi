package session_test

import (
	"reflect"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 语音、审核等未登记事件不产生信封；快照恢复不改变选择结果。
func TestEnvelopeSelectionAfterSnapshot(t *testing.T) {
	st := &session.State{SessionID: "ses_v1_000_000_s"}
	for i, e := range richLog() {
		e.SessionId, e.Seq = "ses_v1_000_000_s", uint64(i+1)
		selected := session.SelectEnvelope(st, e)
		registered := false
		switch p := e.GetPayload().(type) {
		case *v1.Event_ApprovalRequested, *v1.Event_SessionClosed, *v1.Event_OutputDelivered, *v1.Event_OutputBlocked:
			registered = true
		case *v1.Event_InteractionOpened:
			registered = p.InteractionOpened.GetVersion() != 0
		case *v1.Event_ProposalAccepted:
			k := p.ProposalAccepted.GetControlKind()
			registered = k == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE || k == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL
		case *v1.Event_EffectEvidenceRecorded:
			registered = p.EffectEvidenceRecorded.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED &&
				p.EffectEvidenceRecorded.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING
		}
		if (selected != nil) != registered {
			t.Fatalf("unexpected selection for %T: %+v", e.GetPayload(), selected)
		}
		if st.Created != nil {
			restored, err := session.FromSnapshot(st.Snapshot())
			if err != nil {
				t.Fatal(err)
			}
			if got := session.SelectEnvelope(restored, e); !reflect.DeepEqual(got, selected) {
				t.Fatalf("snapshot changed selection: %+v != %+v", got, selected)
			}
		}
		if err := st.Apply(e); err != nil {
			t.Fatal(err)
		}
	}
}

func TestEffectEnvelopeSelectionAfterSnapshot(t *testing.T) {
	_, st, _, _ := scheduleProjection(t)
	if err := applyNext(st, sampleContractEvents()[0]); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, sampleContractEvents()[2]); err != nil {
		t.Fatal(err)
	}
	for _, closed := range []bool{false, true} {
		if closed {
			if err := applyNext(st, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "exec", By: "user"}}}); err != nil {
				t.Fatal(err)
			}
			if err := applyNext(st, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}); err != nil {
				t.Fatal(err)
			}
		}
		restored, err := session.FromSnapshot(st.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		for outcome, want := range map[v1.OutcomeKnowledge]outbox.Kind{
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING:           "",
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:           outbox.EffectUnknown,
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:         outbox.EffectReconciled,
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:  outbox.EffectReconciled,
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW: outbox.EffectReconciled,
		} {
			if closed {
				want = outbox.EffectReconciledAfterClose
			}
			e := sampleContractEvents()[4]
			e.GetEffectEvidenceRecorded().OutcomeKnowledge = outcome
			e.Seq = st.Seq + 1
			env := session.SelectEnvelope(st, e)
			if !reflect.DeepEqual(env, session.SelectEnvelope(restored, e)) {
				t.Fatalf("snapshot changed selection for %s", outcome)
			}
			if want == "" && env != nil || want != "" && (env == nil || env.Kind != want || env.CallID != "effect") {
				t.Fatalf("closed=%v outcome=%s envelope=%+v want %s", closed, outcome, env, want)
			}
		}
	}
}

func TestOutputEnvelopeSelectionAfterSnapshot(t *testing.T) {
	_, st, _, _ := scheduleProjection(t)
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "r1", BizVersion: "v1", ExecEpoch: 1}}}); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, sampleContractEvents()[2]); err != nil {
		t.Fatal(err)
	}
	restored, err := session.FromSnapshot(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []*v1.Event{
		{Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{
			ExecId: "r1", ProposalId: "p1", EffectId: "effect", ParamsJson: []byte(`{"text":"ok"}`),
		}}},
		{Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
			ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", EffectId: "effect", Reason: "moderation_blocked",
		}}},
	} {
		e.SessionId, e.Seq = st.SessionID, st.Seq+1
		env := session.SelectEnvelope(st, e)
		if !reflect.DeepEqual(env, session.SelectEnvelope(restored, e)) {
			t.Fatalf("snapshot changed output selection for %T", e.GetPayload())
		}
		if env == nil || env.ProposalID != "p1" || env.EffectID != "effect" {
			t.Fatalf("unexpected output envelope: %+v", env)
		}
	}
}
