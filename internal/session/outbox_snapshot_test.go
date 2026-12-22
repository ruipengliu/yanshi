package session_test

import (
	"reflect"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/outbox"
	"yanshi/internal/session"
)

// 语音、压缩、审核等未登记事件不产生信封；快照恢复不改变选择结果。
func TestEnvelopeSelectionAfterSnapshot(t *testing.T) {
	st := &session.State{SessionID: "ses_v1_000_000_s"}
	for i, e := range richLog() {
		e.SessionId, e.Seq = "ses_v1_000_000_s", uint64(i+1)
		selected := session.SelectEnvelope(st, e)
		registered := false
		switch p := e.GetPayload().(type) {
		case *v1.Event_RunCompleted, *v1.Event_RunFailed, *v1.Event_ApprovalRequested, *v1.Event_SessionClosed, *v1.Event_BackgroundCancelled:
			registered = true
		case *v1.Event_RunRequested:
			registered = session.BackgroundInput(p.RunRequested.GetInput()) != nil
		case *v1.Event_Steered:
			registered = session.BackgroundInput(p.Steered.GetInput()) != nil
		}
		if (selected != nil) != registered {
			t.Fatalf("unexpected selection for %T", e.GetPayload())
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
	if err := applyNext(st, p0Events()[2]); err != nil {
		t.Fatal(err)
	}
	for _, closed := range []bool{false, true} {
		if closed {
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
			e := p0Events()[4]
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
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, &v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "r1", Attempt: 1}}}); err != nil {
		t.Fatal(err)
	}
	if err := applyNext(st, p0Events()[2]); err != nil {
		t.Fatal(err)
	}
	restored, err := session.FromSnapshot(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []*v1.Event{
		{Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{
			RunId: "r1", ProposalId: "p1", EffectId: "effect", ParamsJson: []byte(`{"text":"ok"}`),
		}}},
		{Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
			RunId: "r1", Attempt: 1, ProposalId: "p1", EffectId: "effect", Reason: "moderation_blocked",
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
