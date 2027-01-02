package core

import (
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func testSessionAndExec() (*State, *Execution) {
	st := &State{SessionID: "ses_1"}
	exec := &Execution{
		ExecID:     "exec_1",
		ExecEpoch:  2,
		BizVersion: "v1",
		Status:     ExecutionRunning,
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
	row := EffectRecord{
		SessionID:         st.SessionID,
		EffectID:          "eff_1",
		ExecID:            exec.ExecID,
		ProposalID:        "p1",
		AdapterID:         "output",
		CapabilityID:      "output",
		CapabilityVersion: "1",
		DeliveryNo:        1,
		DispatchEpoch:     1,
		CancelDisposition: EffectCancelledBeforeDispatch,
	}
	if _, err := PlanEffectDispatch(st, exec, EffectRecord{}); err == nil {
		t.Fatal("expected invalid error for zero DeliveryNo/DispatchEpoch")
	}
	dispDec, err := PlanEffectDispatch(st, exec, row)
	if err != nil || len(dispDec.Events) != 1 || dispDec.Events[0].GetEffectDispatched().GetEffectId() != "eff_1" {
		t.Fatalf("unexpected dispatch decision: %v %v", dispDec, err)
	}
	cancelDec := PlanEffectCancel(st, exec, row, "denied", true)
	if !cancelDec.Wake || len(cancelDec.Events) != 1 ||
		cancelDec.Events[0].GetEffectCancelRequested().GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT ||
		cancelDec.Events[0].GetEffectCancelRequested().GetReason() != "denied" {
		t.Fatalf("unexpected cancel decision: %+v", cancelDec)
	}
	outDec, err := PlanReviewedOutput(st, exec, row, "fact_1", "output:eff_1", []byte(`{"text":"hi"}`), &v1.SafetyProjection{Texts: []string{"hi"}})
	if err != nil || len(outDec.Events) != 2 ||
		outDec.Events[0].GetEffectDispatched().GetEffectId() != "eff_1" ||
		outDec.Events[0].GetEffectDispatched().GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT ||
		outDec.Events[0].GetEffectDispatched().GetOutput().GetProposalId() != row.ProposalID ||
		outDec.Events[1].GetEffectEvidenceRecorded().GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT {
		t.Fatalf("unexpected reviewed output decision: %+v %v", outDec, err)
	}
}

func TestPlanEffectEvidenceTaintAndWake(t *testing.T) {
	st, exec := testSessionAndExec()
	row := EffectRecord{
		SessionID:         st.SessionID,
		EffectID:          "eff_1",
		DispatchEpoch:     2,
		OutcomeKnowledge:  EffectSucceeded,
		CancelDisposition: EffectCancelNone,
	}
	prior := EffectTrack{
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
	row := EffectRecord{
		SessionID:     st.SessionID,
		EffectID:      "eff_i",
		DeliveryNo:    1,
		DispatchEpoch: 1,
	}
	openDec, err := PlanInteractionOpen(st, exec, row, &v1.InteractionDisclosure{ExecId: exec.ExecID, Version: 1})
	if err != nil || len(openDec.Events) != 1 || openDec.Events[0].GetEffectDispatched().GetInteraction().GetExecId() != exec.ExecID ||
		openDec.Events[0].GetEffectDispatched().GetKind() != v1.EffectKind_EFFECT_KIND_INTERACTION {
		t.Fatalf("unexpected open decision: %+v %v", openDec, err)
	}
	respDec, err := PlanInteractionRespond(st, exec, row, InteractionRespondSpec{
		Version:    1,
		ResponseID: "r1",
		Responder:  "u1",
		Provenance: v1.Provenance_PROVENANCE_USER_DIRECT,
	})
	if err != nil || !respDec.Wake || len(respDec.Events) != 1 ||
		respDec.Events[0].GetEffectEvidenceRecorded().GetReceiverReceiptId() != "r1" ||
		respDec.Events[0].GetEffectEvidenceRecorded().GetKind() != v1.EffectKind_EFFECT_KIND_INTERACTION ||
		respDec.Events[0].GetEffectEvidenceRecorded().GetInteractionVersion() != 1 ||
		respDec.Events[0].GetEffectEvidenceRecorded().GetReportedBy() != "u1" {
		t.Fatalf("unexpected respond decision: %+v %v", respDec, err)
	}
}
