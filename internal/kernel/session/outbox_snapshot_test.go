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
		selected := session.SelectEnvelopes(st, e)
		registered := false
		switch p := e.GetPayload().(type) {
		case *v1.Event_ApprovalRequested, *v1.Event_SessionClosed:
			registered = true
		case *v1.Event_EffectDispatched:
			registered = p.EffectDispatched.GetInteraction().GetVersion() != 0 || p.EffectDispatched.GetOutput() != nil
		case *v1.Event_EffectCancelRequested:
			registered = p.EffectCancelRequested.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT
		case *v1.Event_ProposalAccepted:
			k := p.ProposalAccepted.GetControlKind()
			registered = k == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE || k == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL
		case *v1.Event_EffectEvidenceRecorded:
			registered = p.EffectEvidenceRecorded.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED &&
				p.EffectEvidenceRecorded.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING
		}
		if (len(selected) > 0) != registered {
			t.Fatalf("unexpected selection for %T: %+v", e.GetPayload(), selected)
		}
		if st.Created != nil {
			restored, err := session.FromSnapshot(st.Snapshot())
			if err != nil {
				t.Fatal(err)
			}
			if got := session.SelectEnvelopes(restored, e); !reflect.DeepEqual(got, selected) {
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
			envs := session.SelectEnvelopes(st, e)
			if !reflect.DeepEqual(envs, session.SelectEnvelopes(restored, e)) {
				t.Fatalf("snapshot changed selection for %s", outcome)
			}
			if want == "" && len(envs) != 0 || want != "" && (len(envs) != 1 || envs[0].Kind != want || envs[0].EffectID != "effect") {
				t.Fatalf("closed=%v outcome=%s envelopes=%+v want %s", closed, outcome, envs, want)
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
		{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "effect", AdapterId: "output", CapabilityVersion: "v1",
			Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "r1", ProposalId: "p1", ParamsJson: []byte(`{"text":"ok"}`)}},
		}}},
		{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: "effect_blk", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", Reason: "moderation_blocked",
		}}},
	} {
		e.SessionId, e.Seq = st.SessionID, st.Seq+1
		envs := session.SelectEnvelopes(st, e)
		if !reflect.DeepEqual(envs, session.SelectEnvelopes(restored, e)) {
			t.Fatalf("snapshot changed output selection for %T", e.GetPayload())
		}
		if len(envs) != 1 || envs[0].ProposalID != "p1" || envs[0].EffectID == "" {
			t.Fatalf("unexpected output envelopes: %+v", envs)
		}
	}
}
