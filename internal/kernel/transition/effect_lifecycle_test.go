package transition

import (
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func testSessionAndExec() (*session.State, *session.Execution) {
	st := &session.State{SessionID: "ses_1"}
	exec := &session.Execution{
		ExecID:     "exec_1",
		ExecEpoch:  2,
		BizVersion: "v1",
		Status:     session.ExecutionRunning,
		Active:     true,
		StateRev:   3,
	}
	st.Created = &v1.SessionCreated{BusinessLine: "bl", EndUser: "u1"}
	st.Seq = 10
	return st, exec
}

func TestPlanProposalAcceptance(t *testing.T) {
	st, exec := testSessionAndExec()
	deadline := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	accepted := &v1.ProposalAccepted{
		ExecId:      exec.ExecID,
		ExecEpoch:   exec.ExecEpoch,
		ProposalId:  "p1",
		StateRev:    exec.StateRev + 1,
		EffectIds:   []string{"eff_1"},
		ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
	}
	dec, reply := PlanProposalAcceptance(st, exec, accepted, []byte(`{"eff_1":{}}`), []ProposalApprovalSpec{{
		EffectID: "eff_1",
		Summary:  "transfer",
		Deadline: deadline,
	}})
	if !dec.Wake || len(dec.Events) != 2 {
		t.Fatalf("unexpected decision: wake=%v events=%d", dec.Wake, len(dec.Events))
	}
	if reply.AcceptedSeq != 11 || reply.StateRev != 4 || reply.FactsThrough != 10 {
		t.Fatalf("unexpected reply: %+v", reply)
	}
	if dec.Events[1].GetApprovalRequested().GetEffectId() != "eff_1" {
		t.Fatalf("missing approval requested event")
	}
}

func TestPlanEffectDispatchCancelAndOutput(t *testing.T) {
	st, exec := testSessionAndExec()
	row := storage.Effect{
		Key:               storage.Key{SessionID: st.SessionID, EffectID: "eff_1"},
		ExecID:            exec.ExecID,
		ProposalID:        "p1",
		AdapterID:         "output",
		CapabilityID:      "output",
		CapabilityVersion: "1",
		DeliveryNo:        1,
		DispatchEpoch:     1,
		CancelDisposition: storage.EffectCancelledBeforeDispatch,
	}
	if _, err := PlanEffectDispatch(st, exec, storage.Effect{}); err == nil {
		t.Fatal("expected invalid error for zero DeliveryNo/DispatchEpoch")
	}
	dispDec, err := PlanEffectDispatch(st, exec, row)
	if err != nil || len(dispDec.Events) != 1 || dispDec.Events[0].GetEffectDispatched().GetEffectId() != "eff_1" {
		t.Fatalf("unexpected dispatch decision: %v %v", dispDec, err)
	}
	cancelDec := PlanEffectCancel(st, exec, row, "denied", true)
	if !cancelDec.Wake || len(cancelDec.Events) != 2 || cancelDec.Events[1].GetOutputBlocked().GetReason() != "denied" {
		t.Fatalf("unexpected cancel decision: %+v", cancelDec)
	}
	outDec, err := PlanReviewedOutput(st, exec, row, "fact_1", "output:eff_1", []byte(`{"text":"hi"}`), &v1.SafetyProjection{Texts: []string{"hi"}})
	if err != nil || len(outDec.Events) != 3 || outDec.Events[2].GetOutputDelivered().GetEffectId() != "eff_1" {
		t.Fatalf("unexpected reviewed output decision: %+v %v", outDec, err)
	}
}

func TestPlanEffectEvidenceTaintAndWake(t *testing.T) {
	st, exec := testSessionAndExec()
	row := storage.Effect{
		Key:               storage.Key{SessionID: st.SessionID, EffectID: "eff_1"},
		DispatchEpoch:     2,
		OutcomeKnowledge:  storage.EffectSucceeded,
		CancelDisposition: storage.EffectCancelNone,
	}
	prior := session.EffectTrack{
		OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING,
		CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
	}
	dec, err := PlanEffectEvidence(st, exec, prior, row, EvidenceSpec{
		EffectID:          "eff_1",
		FactID:            "fact_1",
		ReceiverReceiptID: "rcpt_1",
		Labels:            []string{"taint:untrusted_external"},
		Untrusted:         true,
	}, nil)
	if err != nil || !dec.Wake || len(dec.Events) != 1 {
		t.Fatalf("unexpected evidence decision: %+v %v", dec, err)
	}
	if dec.Events[0].GetEnvelope().GetProvenance() != v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED {
		t.Fatalf("expected untrusted provenance, got %v", dec.Events[0].GetEnvelope().GetProvenance())
	}
	// AfterClose 不得唤醒。
	decClosed, err := PlanEffectEvidence(st, exec, prior, row, EvidenceSpec{
		EffectID:          "eff_1",
		FactID:            "fact_1",
		ReceiverReceiptID: "rcpt_1",
		AfterClose:        true,
	}, nil)
	if err != nil || decClosed.Wake {
		t.Fatalf("after-close evidence must not wake: wake=%v err=%v", decClosed.Wake, err)
	}
}

func TestPlanInteractionOpenAndRespond(t *testing.T) {
	st, exec := testSessionAndExec()
	row := storage.Effect{
		Key:           storage.Key{SessionID: st.SessionID, EffectID: "eff_i"},
		DeliveryNo:    1,
		DispatchEpoch: 1,
	}
	openDec, err := PlanInteractionOpen(st, exec, row, &v1.InteractionOpened{InteractionId: "eff_i", ExecId: exec.ExecID})
	if err != nil || len(openDec.Events) != 2 || openDec.Events[1].GetInteractionOpened().GetInteractionId() != "eff_i" {
		t.Fatalf("unexpected open decision: %+v %v", openDec, err)
	}
	respDec, err := PlanInteractionRespond(st, exec, row, &v1.InteractionResponded{InteractionId: "eff_i", ResponseId: "r1"}, v1.Provenance_PROVENANCE_USER_DIRECT, nil)
	if err != nil || !respDec.Wake || len(respDec.Events) != 2 || respDec.Events[1].GetEffectEvidenceRecorded().GetReceiverReceiptId() != "r1" {
		t.Fatalf("unexpected respond decision: %+v %v", respDec, err)
	}
}
