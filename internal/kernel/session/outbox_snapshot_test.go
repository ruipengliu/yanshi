package session_test

import (
	"reflect"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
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
		case *v2.Event_ApprovalRequested, *v2.Event_SessionClosed, *v2.Event_OutputDelivered, *v2.Event_OutputBlocked:
			registered = true
		case *v2.Event_InteractionOpened:
			registered = p.InteractionOpened.GetVersion() != 0
		case *v2.Event_ProposalAccepted:
			k := p.ProposalAccepted.GetControlKind()
			registered = k == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE || k == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL
		case *v2.Event_EffectEvidenceRecorded:
			registered = p.EffectEvidenceRecorded.GetOutcomeKnowledge() != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED &&
				p.EffectEvidenceRecorded.GetOutcomeKnowledge() != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING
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
			if err := applyNext(st, &v2.Event{Payload: &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: "exec", By: "user"}}}); err != nil {
				t.Fatal(err)
			}
			if err := applyNext(st, &v2.Event{Payload: &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{By: "user"}}}); err != nil {
				t.Fatal(err)
			}
		}
		restored, err := session.FromSnapshot(st.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		for outcome, want := range map[v2.OutcomeKnowledge]outbox.Kind{
			v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING:           "",
			v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:           outbox.EffectUnknown,
			v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:         outbox.EffectReconciled,
			v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:  outbox.EffectReconciled,
			v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW: outbox.EffectReconciled,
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
	if err := applyNext(st, &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "r1", BizVersion: "v1", ExecEpoch: 1}}}); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, sampleContractEvents()[2]); err != nil {
		t.Fatal(err)
	}
	restored, err := session.FromSnapshot(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []*v2.Event{
		{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
			ExecId: "r1", ProposalId: "p1", EffectId: "effect", ParamsJson: []byte(`{"text":"ok"}`),
		}}},
		{Payload: &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{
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
