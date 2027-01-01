package feed

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// AuditID 用稳定的指纹关联因果关系。只认可固定格式的指纹，以便离线检视已脱敏的导出。
func AuditID(id string) string {
	if id == "" || (strings.HasPrefix(id, "sha256_") && digest(id[7:]) != "") {
		return id
	}
	sum := sha256.Sum256([]byte(id))
	return "sha256_" + hex.EncodeToString(sum[:])
}

func digest(s string) string {
	if len(s) != 64 {
		return ""
	}
	if _, err := hex.DecodeString(s); err != nil {
		return ""
	}
	return strings.ToLower(s)
}

var allowedAuditCodes = map[string]bool{
	"barrier_exhausted":         true,
	"target_error":              true,
	"decider_timeout":           true,
	"decider_unreachable":       true,
	"invalid_proposal":          true,
	"mandatory_rejected":        true,
	"policy_denied":             true,
	"moderation_blocked":        true,
	"data_label_blocked":        true,
	"budget_exceeded":           true,
	"approval_denied":           true,
	"approval_expired":          true,
	"execution_interrupted":     true,
	"interrupted":               true,
	"session_closed":            true,
	"effect_failed":             true,
	"effect_unknown":            true,
	"cancelled":                 true,
	"max_takeovers_exceeded":    true,
	"max_model_errors_exceeded": true,
	"call_budget_exceeded":      true,
	"waiting_effects":           true,
	"waiting_timer":             true,
	"timer":                     true,
	"effects":                   true,
	"revoked":                   true,
	"not_found":                 true,
	"deleted":                   true,
	"closed":                    true,
	"expired":                   true,
	"replayed":                  true,
	"mismatch":                  true,
	"invalid":                   true,
	"business_error":            true,
}

// AuditCode 仅放行受控闭集中的内核错误/阻断/原因代码；未知值一律脱敏为 "custom_redacted"，
// 防止业务侧自定义错误或强制约束名称夹带 PII 进入审计与诊断输出。
func AuditCode(raw string) string {
	if raw == "" {
		return ""
	}
	if allowedAuditCodes[raw] {
		return raw
	}
	return "custom_redacted"
}

func auditTarget(t *v1.TargetRef) *v1.TargetRef {
	if t == nil {
		return nil
	}
	return &v1.TargetRef{TargetId: AuditID(t.GetTargetId()), Version: AuditID(t.GetVersion())}
}

// Audit 逐字段构造审计投影，不复制原始信封、未知字段、正文或自由文本。
// 未纳入审计树的事件只保留序号占位，使读者能核对分页连续性。
func Audit(e *v1.Event) *v1.Event {
	out := &v1.Event{SessionId: AuditID(e.GetSessionId()), Seq: e.GetSeq(), Time: publicTime(e.GetTime())}
	if mandatory := e.GetEnvelope().GetMandatory(); len(mandatory) > 0 {
		redacted := make([]*v1.MandatoryConstraint, len(mandatory))
		for i, c := range mandatory {
			redacted[i] = &v1.MandatoryConstraint{Kind: AuditCode(c.GetKind()), Version: c.GetVersion()}
		}
		out.Envelope = &v1.EventEnvelope{Mandatory: redacted}
	}
	switch p := e.GetPayload().(type) {
	case *v1.Event_SessionCreated:
		m := p.SessionCreated
		out.Payload = &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: AuditID(m.GetBusinessLine()), Target: auditTarget(m.GetTarget())}}
	case *v1.Event_TargetSwitched:
		out.Payload = &v1.Event_TargetSwitched{TargetSwitched: &v1.TargetSwitched{To: auditTarget(p.TargetSwitched.GetTo())}}
	case *v1.Event_SessionClosed:
		out.Payload = &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{}}
	case *v1.Event_InputAccepted:
		out.Payload = &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: AuditID(p.InputAccepted.GetExecId())}}
	case *v1.Event_ExecutionStarted:
		m := p.ExecutionStarted
		out.Payload = &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: AuditID(m.GetExecId()), ExecEpoch: m.GetExecEpoch()}}
	case *v1.Event_ExecutionSuspended:
		m := p.ExecutionSuspended
		out.Payload = &v1.Event_ExecutionSuspended{ExecutionSuspended: &v1.ExecutionSuspended{ExecId: AuditID(m.GetExecId()), ExecEpoch: m.GetExecEpoch(), Reason: AuditCode(m.GetReason())}}
	case *v1.Event_ExecutionInterrupted:
		out.Payload = &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: AuditID(p.ExecutionInterrupted.GetExecId())}}
	case *v1.Event_ProposalAccepted:
		m := p.ProposalAccepted
		q := &v1.ProposalAccepted{
			ExecId:         AuditID(m.GetExecId()),
			ProposalId:     AuditID(m.GetProposalId()),
			ExecEpoch:      m.GetExecEpoch(),
			StateRev:       m.GetStateRev(),
			ConsumedSeq:    m.GetConsumedSeq(),
			ControlKind:    m.GetControlKind(),
			ProposalSha256: digest(m.GetProposalSha256()),
			FailureCode:    AuditCode(m.GetFailureCode()),
		}
		for _, id := range m.GetEffectIds() {
			q.EffectIds = append(q.EffectIds, AuditID(id))
		}
		for _, id := range m.GetWaitEffectIds() {
			q.WaitEffectIds = append(q.WaitEffectIds, AuditID(id))
		}
		out.Payload = &v1.Event_ProposalAccepted{ProposalAccepted: q}
	case *v1.Event_ApprovalRequested:
		out.Payload = &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{EffectId: AuditID(p.ApprovalRequested.GetEffectId())}}
	case *v1.Event_ApprovalDecided:
		m := p.ApprovalDecided
		out.Payload = &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{EffectId: AuditID(m.GetEffectId()), Approved: m.GetApproved()}}
	case *v1.Event_EffectDispatched:
		m := p.EffectDispatched
		out.Payload = &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId:          AuditID(m.GetEffectId()),
			AdapterId:         AuditID(m.GetAdapterId()),
			CapabilityId:      AuditID(m.GetCapabilityId()),
			CapabilityVersion: AuditID(m.GetCapabilityVersion()),
			ApprovalProofId:   AuditID(m.GetApprovalProofId()),
			ParamsSha256:      digest(m.GetParamsSha256()),
			ProjectionSha256:  digest(m.GetProjectionSha256()),
			DeliveryNo:        m.GetDeliveryNo(),
			DispatchEpoch:     m.GetDispatchEpoch(),
		}}
	case *v1.Event_EffectCancelRequested:
		out.Payload = &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: AuditID(p.EffectCancelRequested.GetEffectId())}}
	case *v1.Event_EffectEvidenceRecorded:
		m := p.EffectEvidenceRecorded
		out.Payload = &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: AuditID(m.GetEffectId()), DispatchEpoch: m.GetDispatchEpoch(), OutcomeKnowledge: m.GetOutcomeKnowledge(), CancelDisposition: m.GetCancelDisposition(), EvidenceSha256: digest(m.GetEvidenceSha256())}}
	case *v1.Event_OutputDelivered:
		m := p.OutputDelivered
		out.Payload = &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{ExecId: AuditID(m.GetExecId()), EffectId: AuditID(m.GetEffectId())}}
	case *v1.Event_OutputBlocked:
		m := p.OutputBlocked
		b := &v1.OutputBlocked{
			ExecId:     AuditID(m.GetExecId()),
			ExecEpoch:  m.GetExecEpoch(),
			ProposalId: AuditID(m.GetProposalId()),
			EffectId:   AuditID(m.GetEffectId()),
			Reason:     AuditCode(m.GetReason()),
		}
		for _, lbl := range m.GetLabels() {
			b.Labels = append(b.Labels, AuditID(lbl))
		}
		out.Payload = &v1.Event_OutputBlocked{OutputBlocked: b}
	}
	return out
}
