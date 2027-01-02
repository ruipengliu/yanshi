package cli

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
)

func TestExplainRedactsAllCanaryPIIAndPopulatesAllSections(t *testing.T) {
	const (
		canaryText    = "CANARY_SECRET_USER_TEXT"
		canaryParams  = "CANARY_SECRET_TOOL_PARAMS"
		canarySummary = "CANARY_SECRET_APPROVAL_SUMMARY"
		canaryBy      = "CANARY_SECRET_APPROVER"
		canaryCode    = "CANARY_SECRET_FAILURE_CODE"
		canaryReason  = "CANARY_SECRET_BLOCK_REASON"
		canaryLabel   = "CANARY_SECRET_DATA_LABEL"
		canaryKind    = "CANARY_SECRET_MANDATORY_KIND"
		canaryVal     = "CANARY_SECRET_MANDATORY_BYTES"
		canaryCap     = "CANARY_SECRET_CAPABILITY_ID"
		canaryUnknown = "CANARY_SECRET_UNKNOWN_WIRE"
		validDigest   = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)

	e1 := &v1.Event{
		SessionId: "ses-raw-1",
		Seq:       1,
		Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: "exec-1", ExecEpoch: 1, BizVersion: "v1",
		}},
	}
	e2 := &v1.Event{
		SessionId: "ses-raw-1",
		Seq:       2,
		Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: "exec-1",
			Input:  []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: canaryText}}}},
		}},
	}
	e3 := &v1.Event{
		SessionId: "ses-raw-1",
		Seq:       3,
		Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: "exec-1", ExecEpoch: 2, BizVersion: "v1",
		}},
	}
	e4 := &v1.Event{
		SessionId: "ses-raw-1",
		Seq:       4,
		Envelope: &v1.EventEnvelope{
			DataLabels: []string{canaryLabel},
			Mandatory:  []*v1.MandatoryConstraint{{Kind: canaryKind, Version: 2, Value: []byte(canaryVal)}},
		},
		Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId:         "exec-1",
			ProposalId:     "prop-target",
			ExecEpoch:      2,
			StateRev:       1,
			ConsumedSeq:    2,
			ProposalSha256: validDigest,
			ControlKind:    v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
			FailureCode:    canaryCode,
			WaitEffectIds:  []string{"eff-1"},
			ExactSnapshot:  []byte(canaryParams),
		}},
	}
	e4.ProtoReflect().SetUnknown(protowire.AppendString(protowire.AppendTag(nil, 9999, protowire.BytesType), canaryUnknown))
	e5 := &v1.Event{
		SessionId: "ses-raw-1",
		Seq:       5,
		Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
			EffectId: "eff-1", Summary: canarySummary,
		}},
	}
	e6 := &v1.Event{
		SessionId: "ses-raw-1",
		Seq:       6,
		Payload: &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{
			EffectId: "eff-1", Approved: true, By: canaryBy,
		}},
	}
	e7 := &v1.Event{
		SessionId: "ses-raw-1",
		Seq:       7,
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "eff-1", AdapterId: "adp-1", CapabilityId: canaryCap, CapabilityVersion: "v1",
			ApprovalProofId: "proof-1", DeliveryNo: 1, DispatchEpoch: 2,
			ParamsSha256: validDigest, ProjectionSha256: validDigest,
		}},
	}
	e8 := &v1.Event{
		SessionId: "ses-raw-1",
		Seq:       8,
		Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: "eff-1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "exec-1", ExecEpoch: 2, ProposalId: "prop-target",
			Reason: canaryReason, Labels: []string{canaryLabel},
		}},
	}
	e9 := &v1.Event{
		SessionId: "ses-raw-1",
		Seq:       9,
		Payload:   &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: canaryBy, Reason: canaryReason}},
	}
	e10 := &v1.Event{
		SessionId: "ses-raw-1",
		Seq:       10,
		Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "eff-1", DispatchEpoch: 2,
			OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
			CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED,
			EvidenceSha256:    validDigest,
		}},
	}
	events := []*v1.Event{e1, e2, e3, e4, e5, e6, e7, e8, e9, e10}

	report := BuildExplainReport(events, "prop-target")
	if len(report.BarrierDiagnostics) != 1 {
		t.Fatalf("BarrierDiagnostics len = %d, want 1", len(report.BarrierDiagnostics))
	}
	bd := report.BarrierDiagnostics[0]
	if bd.FailureCode != "custom_redacted" || bd.UnconsumedLag != 1 || bd.EpochTakeovers != 1 || bd.ProposalID != feed.AuditID("prop-target") {
		t.Fatalf("unexpected barrier diagnostic: %+v", bd)
	}
	if len(report.BlockedOutputs) != 1 || report.BlockedOutputs[0].Reason != "custom_redacted" {
		t.Fatalf("unexpected blocked outputs: %+v", report.BlockedOutputs)
	}
	if len(report.EffectReconciliations) != 1 || !report.EffectReconciliations[0].AfterClose || report.EffectReconciliations[0].Outcome != "UNKNOWN" {
		t.Fatalf("unexpected effect reconciliations: %+v", report.EffectReconciliations)
	}
	if len(report.ConstraintAndDigestAudit.MandatoryConstraints) != 1 ||
		report.ConstraintAndDigestAudit.MandatoryConstraints[0].Kind != "custom_redacted" ||
		report.ConstraintAndDigestAudit.ApprovalsApproved != 1 ||
		report.ConstraintAndDigestAudit.DispatchesWithParamsSHA != 1 ||
		report.ConstraintAndDigestAudit.EvidencesWithSHA != 1 {
		t.Fatalf("unexpected constraint/digest audit: %+v", report.ConstraintAndDigestAudit)
	}

	// Verify already-hashed sha256_ proposal filter also matches.
	if filtered := BuildExplainReport(events, feed.AuditID("prop-target")); len(filtered.BarrierDiagnostics) != 1 {
		t.Fatalf("sha256_ filter returned %d diagnostics, want 1", len(filtered.BarrierDiagnostics))
	}
	if miss := BuildExplainReport(events, "other-prop"); len(miss.BarrierDiagnostics) != 0 || len(miss.BlockedOutputs) != 0 {
		t.Fatalf("mismatched filter should yield empty proposal sections: %+v", miss)
	}

	// Assert ZERO canary substrings in both JSON and rendered text outputs!
	jsonBytes, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	var textBuf bytes.Buffer
	if err := RenderExplain(&textBuf, report); err != nil {
		t.Fatal(err)
	}
	for name, out := range map[string]string{"json": string(jsonBytes), "text": textBuf.String()} {
		if strings.Contains(out, "CANARY_SECRET") {
			t.Fatalf("zero-PII violation in %s output: %s", name, out)
		}
	}
}
