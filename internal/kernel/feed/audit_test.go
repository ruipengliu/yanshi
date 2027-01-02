package feed

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestAuditCodeClosedSetAndProjections(t *testing.T) {
	originalCodes := []string{
		"barrier_exhausted", "target_error", "decider_timeout", "decider_unreachable",
		"invalid_proposal", "mandatory_rejected", "policy_denied", "moderation_blocked",
		"data_label_blocked", "budget_exceeded", "approval_denied", "approval_expired",
		"execution_interrupted", "interrupted", "session_closed", "effect_failed",
		"effect_unknown", "cancelled", "max_takeovers_exceeded", "max_decider_errors_exceeded",
		"waiting_effects", "waiting_timer", "timer", "effects",
		"revoked", "not_found", "deleted", "closed",
		"expired", "replayed", "mismatch", "invalid",
		"business_error",
	}
	failureCodes := []string{
		"config_error", "target_not_found", "max_revisions_exceeded", "generation_exhausted",
		"disclosure_denied", "decider_failed", "proposal_rejected", "internal_error",
		"effect_failed_after_done", "effect_conflicted_review_after_done", "effect_outcome_unknown_after_done",
	}
	cancelReasons := []string{"invalid_safety_projection", "approval_timeout"}
	suspendReasons := []string{"backoff", "handoff", "pool", "shutdown"}
	mandatoryKinds := []string{"kernel.inherited_disclosure", "kernel.effect_disclosures"}

	if got := AuditCode(""); got != "" {
		t.Fatalf("AuditCode(%q) = %q, want empty", "", got)
	}
	for _, code := range originalCodes {
		if got := AuditCode(code); got != code {
			t.Errorf("AuditCode(%q) = %q, want preserved", code, got)
		}
	}

	// 11 个内核 ProposalAccepted.FailureCode：AuditCode、Audit 与 AudienceEndUser 均原样保留。
	for _, code := range failureCodes {
		if got := AuditCode(code); got != code {
			t.Errorf("AuditCode(%q) = %q, want preserved", code, got)
		}
		ev := &v1.Event{
			Id: "e-fail", SessionId: "ses", Seq: 1,
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: "exec-1", ProposalId: "prop-1",
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
				FailureCode: code,
			}},
		}
		if got := Audit(ev).GetProposalAccepted().GetFailureCode(); got != code {
			t.Errorf("Audit(ProposalAccepted) failure_code = %q, want %q", got, code)
		}
		pub, ok := Project(ev, AudienceEndUser)
		if !ok || pub.GetProposalAccepted().GetFailureCode() != code {
			t.Errorf("Project(ProposalAccepted FAIL) = (%v, %v), want failure_code=%q", pub, ok, code)
		}
	}

	// 2 个内核 EffectCancelRequested.Reason：AuditCode、Audit 与 AudienceEndUser(OUTPUT) 均原样保留。
	for _, reason := range cancelReasons {
		if got := AuditCode(reason); got != reason {
			t.Errorf("AuditCode(%q) = %q, want preserved", reason, got)
		}
		ev := &v1.Event{
			Id: "e-cancel", SessionId: "ses", Seq: 2,
			Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
				EffectId: "eff-out", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
				ExecId: "exec-1", ExecEpoch: 1, ProposalId: "prop-1",
				Reason: reason,
			}},
		}
		if got := Audit(ev).GetEffectCancelRequested().GetReason(); got != reason {
			t.Errorf("Audit(EffectCancelRequested) reason = %q, want %q", got, reason)
		}
		pub, ok := Project(ev, AudienceEndUser)
		if !ok || pub.GetEffectCancelRequested().GetReason() != reason {
			t.Errorf("Project(EffectCancelRequested OUTPUT) = (%v, %v), want reason=%q", pub, ok, reason)
		}
	}

	// 4 个 runtime ExecutionSuspended.Reason / handoff 原因：AuditCode 与 Audit 均原样保留。
	for _, reason := range suspendReasons {
		if got := AuditCode(reason); got != reason {
			t.Errorf("AuditCode(%q) = %q, want preserved", reason, got)
		}
		ev := &v1.Event{
			Id: "e-susp", SessionId: "ses", Seq: 3,
			Payload: &v1.Event_ExecutionSuspended{ExecutionSuspended: &v1.ExecutionSuspended{
				ExecId: "exec-1", ExecEpoch: 1, Reason: reason,
			}},
		}
		if got := Audit(ev).GetExecutionSuspended().GetReason(); got != reason {
			t.Errorf("Audit(ExecutionSuspended) reason = %q, want %q", got, reason)
		}
	}

	// 2 个 core 内置 MandatoryConstraint.Kind：AuditCode 与 Audit(Envelope.Mandatory) 均原样保留。
	for _, kind := range mandatoryKinds {
		if got := AuditCode(kind); got != kind {
			t.Errorf("AuditCode(%q) = %q, want preserved", kind, got)
		}
		ev := &v1.Event{
			Id: "e-mand", SessionId: "ses", Seq: 4,
			Envelope: &v1.EventEnvelope{Mandatory: []*v1.MandatoryConstraint{{Kind: kind, Version: 1}}},
			Payload:  &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{}},
		}
		got := Audit(ev).GetEnvelope().GetMandatory()
		if len(got) != 1 || got[0].GetKind() != kind || got[0].GetVersion() != 1 {
			t.Errorf("Audit(Envelope.Mandatory) = %v, want kind=%q version=1", got, kind)
		}
	}

	// 未知外部自定义码在 AuditCode、Audit 与 AudienceEndUser 投影中一律脱敏为 "custom_redacted"。
	for _, unknownCode := range []string{"user_pii_reason", "custom.constraint"} {
		if got := AuditCode(unknownCode); got != "custom_redacted" {
			t.Errorf("AuditCode(%q) = %q, want custom_redacted", unknownCode, got)
		}
		failEv := &v1.Event{
			Id: "e-unk-fail", SessionId: "ses", Seq: 5,
			Envelope: &v1.EventEnvelope{Mandatory: []*v1.MandatoryConstraint{{Kind: unknownCode, Version: 1}}},
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: "exec-1", ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
				FailureCode: unknownCode,
			}},
		}
		audFail := Audit(failEv)
		if audFail.GetProposalAccepted().GetFailureCode() != "custom_redacted" {
			t.Errorf("Audit(ProposalAccepted) unknown code leaked: %v", audFail)
		}
		if got := audFail.GetEnvelope().GetMandatory(); len(got) != 1 || got[0].GetKind() != "custom_redacted" {
			t.Errorf("Audit(Envelope.Mandatory) unknown kind leaked: %v", got)
		}
		if pub, ok := Project(failEv, AudienceEndUser); !ok || pub.GetProposalAccepted().GetFailureCode() != "custom_redacted" {
			t.Errorf("Project(ProposalAccepted FAIL) unknown code leaked: (%v, %v)", pub, ok)
		}

		cancelEv := &v1.Event{
			Id: "e-unk-cancel", SessionId: "ses", Seq: 6,
			Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
				EffectId: "eff-out", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
				ExecId: "exec-1", ExecEpoch: 1, ProposalId: "prop-1",
				Reason: unknownCode, Labels: []string{"lbl"},
			}},
		}
		if got := Audit(cancelEv).GetEffectCancelRequested().GetReason(); got != "custom_redacted" {
			t.Errorf("Audit(EffectCancelRequested) unknown reason leaked: %q", got)
		}
		if pub, ok := Project(cancelEv, AudienceEndUser); !ok || pub.GetEffectCancelRequested().GetReason() != "custom_redacted" {
			t.Errorf("Project(EffectCancelRequested OUTPUT) unknown reason leaked: (%v, %v)", pub, ok)
		}

		suspEv := &v1.Event{
			Id: "e-unk-susp", SessionId: "ses", Seq: 7,
			Payload: &v1.Event_ExecutionSuspended{ExecutionSuspended: &v1.ExecutionSuspended{
				ExecId: "exec-1", ExecEpoch: 1, Reason: unknownCode,
			}},
		}
		if got := Audit(suspEv).GetExecutionSuspended().GetReason(); got != "custom_redacted" {
			t.Errorf("Audit(ExecutionSuspended) unknown reason leaked: %q", got)
		}
	}
}

func TestProjectOutputDispatchedSanitizesTime(t *testing.T) {
	unknown := protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 42)
	at := &timestamppb.Timestamp{Seconds: 1700000000, Nanos: 123}
	at.ProtoReflect().SetUnknown(unknown)

	validEv := &v1.Event{
		Id: "e-out-time", SessionId: "ses", Seq: 10, Time: at,
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "eff-out", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
				ExecId: "exec-1", ProposalId: "prop-1", ParamsJson: []byte(`{"text":"hi"}`),
			}},
		}},
	}
	pub, ok := Project(validEv, AudienceEndUser)
	if !ok || pub == nil {
		t.Fatalf("Project(EffectDispatched OUTPUT) = (%v, %v), want exposed", pub, ok)
	}
	wantTime := &timestamppb.Timestamp{Seconds: 1700000000, Nanos: 123}
	if !proto.Equal(pub.GetTime(), wantTime) || len(pub.GetTime().ProtoReflect().GetUnknown()) != 0 {
		t.Fatalf("projected time = %v (unknown=%x), want clean %v", pub.GetTime(), pub.GetTime().ProtoReflect().GetUnknown(), wantTime)
	}
	if len(at.ProtoReflect().GetUnknown()) != len(unknown) {
		t.Fatalf("source timestamp was mutated")
	}

	invalidEv := &v1.Event{
		Id: "e-out-bad-time", SessionId: "ses", Seq: 11,
		Time: &timestamppb.Timestamp{Seconds: 1700000000, Nanos: -1},
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "eff-out", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
				ExecId: "exec-1", ProposalId: "prop-1", ParamsJson: []byte(`{"text":"hi"}`),
			}},
		}},
	}
	pubBad, ok := Project(invalidEv, AudienceEndUser)
	if !ok || pubBad == nil {
		t.Fatalf("Project(EffectDispatched OUTPUT invalid time) = (%v, %v), want exposed", pubBad, ok)
	}
	if pubBad.GetTime() != nil {
		t.Fatalf("invalid timestamp was not stripped to nil: %v", pubBad.GetTime())
	}
}
