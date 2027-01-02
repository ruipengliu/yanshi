package cli

import (
	"fmt"
	"io"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
)

// ExplainReport 是严格零 PII 的诊断报告，聚焦屏障冲突、受阻输出、未知副作用对账与强制约束/摘要审计。
type ExplainReport struct {
	EvidenceScope            string                         `json:"evidence_scope"`
	SessionID                string                         `json:"session_id"`
	SeqRange                 [2]uint64                      `json:"seq_range"`
	EventCount               int                            `json:"event_count"`
	ProposalFilter           string                         `json:"proposal_filter,omitempty"`
	BarrierDiagnostics       []BarrierDiagnostic            `json:"barrier_diagnostics,omitempty"`
	BlockedOutputs           []BlockedOutputDiagnostic      `json:"blocked_outputs,omitempty"`
	EffectReconciliations    []EffectReconciliationEntry    `json:"effect_reconciliations,omitempty"`
	ConstraintAndDigestAudit ConstraintAndDigestAuditReport `json:"constraint_and_digest_audit"`
}

// BarrierDiagnostic 描述单条已接受提案的消费水位差、代次接管与终态/失败代码。
type BarrierDiagnostic struct {
	ProposalID     string   `json:"proposal_id"`
	ProposalSHA256 string   `json:"proposal_sha256,omitempty"`
	ExecID         string   `json:"exec_id"`
	Seq            uint64   `json:"seq"`
	Epoch          uint64   `json:"epoch"`
	StateRev       uint64   `json:"state_rev"`
	ConsumedSeq    uint64   `json:"consumed_seq"`
	UnconsumedLag  uint64   `json:"unconsumed_lag"`
	ControlKind    string   `json:"control_kind"`
	FailureCode    string   `json:"failure_code,omitempty"`
	WaitEffectIDs  []string `json:"wait_effect_ids,omitempty"`
	EpochTakeovers int      `json:"epoch_takeovers"`
}

// BlockedOutputDiagnostic 描述单条被策略或屏障阻断的输出事件（理由与标签严格脱敏）。
type BlockedOutputDiagnostic struct {
	Seq              uint64   `json:"seq"`
	ExecID           string   `json:"exec_id"`
	ExecEpoch        uint64   `json:"exec_epoch,omitempty"`
	ProposalID       string   `json:"proposal_id,omitempty"`
	EffectID         string   `json:"effect_id,omitempty"`
	Reason           string   `json:"reason,omitempty"`
	RedactedLabelIDs []string `json:"redacted_label_ids,omitempty"`
}

// EffectReconciliationEntry 仅收录需要关注的副作用：UNKNOWN、CONFLICTED_REVIEW、FAILED_CONFIRMED、
// 多次投递/世代接管、含取消处置或在会话关闭后才收到证据的副作用。
type EffectReconciliationEntry struct {
	EffectID          string `json:"effect_id"`
	CapabilityID      string `json:"capability_id,omitempty"`
	ApprovalProofID   string `json:"approval_proof_id,omitempty"`
	Deliveries        uint64 `json:"deliveries"`
	MaxDispatchEpoch  uint64 `json:"max_dispatch_epoch"`
	Outcome           string `json:"outcome"`
	CancelDisposition string `json:"cancel_disposition,omitempty"`
	AfterClose        bool   `json:"after_close,omitempty"`
	HasParamsSHA256   bool   `json:"has_params_sha256,omitempty"`
	HasProjSHA256     bool   `json:"has_projection_sha256,omitempty"`
	HasEvidenceSHA256 bool   `json:"has_evidence_sha256,omitempty"`
}

// MandatoryConstraintEntry 记录经闭集校验后的强制约束类型与版本（不含 Value 载荷）。
type MandatoryConstraintEntry struct {
	Seq     uint64 `json:"seq"`
	Kind    string `json:"kind"`
	Version uint32 `json:"version"`
}

// ConstraintAndDigestAuditReport 汇总强制约束、审批结果与关键 SHA-256 摘要完备度。
type ConstraintAndDigestAuditReport struct {
	MandatoryConstraints     []MandatoryConstraintEntry `json:"mandatory_constraints,omitempty"`
	ApprovalsRequested       int                        `json:"approvals_requested"`
	ApprovalsApproved        int                        `json:"approvals_approved"`
	ApprovalsDenied          int                        `json:"approvals_denied"`
	DispatchesWithParamsSHA  int                        `json:"dispatches_with_params_sha256"`
	DispatchesWithProjSHA    int                        `json:"dispatches_with_projection_sha256"`
	EvidencesWithSHA         int                        `json:"evidences_with_sha256"`
	EvidencesMissingSHA      int                        `json:"evidences_missing_sha256"`
	SuspendedEventsWithCodes []SuspendedCodeEntry       `json:"suspended_events,omitempty"`
}

// SuspendedCodeEntry 记录执行挂起事件与闭集脱敏原因码。
type SuspendedCodeEntry struct {
	Seq       uint64 `json:"seq"`
	ExecID    string `json:"exec_id"`
	ExecEpoch uint64 `json:"exec_epoch"`
	Reason    string `json:"reason,omitempty"`
}

// BuildExplainReport 从原始或已脱敏的事件流构造严格零 PII 的诊断报告。
// 所有事件在进入汇总逻辑前均强制经过 feed.Audit 逐字段投影。
func BuildExplainReport(events []*v1.Event, proposalFilter string) ExplainReport {
	report := ExplainReport{
		EvidenceScope: "unverified",
		EventCount:    len(events),
	}
	var filterID string
	if raw := strings.TrimSpace(proposalFilter); raw != "" {
		filterID = feed.AuditID(raw)
		report.ProposalFilter = filterID
	}

	execTakeovers := map[string]int{}
	execMaxEpoch := map[string]uint64{}
	type effTrack struct {
		entry EffectReconciliationEntry
		order int
	}
	effMap := map[string]*effTrack{}
	var effOrder []string
	var closedSeq uint64

	for _, raw := range events {
		if raw == nil {
			continue
		}
		ev := feed.Audit(raw)
		seq := ev.GetSeq()
		if report.SessionID == "" && ev.GetSessionId() != "" {
			report.SessionID = ev.GetSessionId()
		}
		if seq > 0 {
			if report.SeqRange[0] == 0 || seq < report.SeqRange[0] {
				report.SeqRange[0] = seq
			}
			if seq > report.SeqRange[1] {
				report.SeqRange[1] = seq
			}
		}

		for _, mc := range ev.GetEnvelope().GetMandatory() {
			report.ConstraintAndDigestAudit.MandatoryConstraints = append(
				report.ConstraintAndDigestAudit.MandatoryConstraints,
				MandatoryConstraintEntry{Seq: seq, Kind: mc.GetKind(), Version: mc.GetVersion()},
			)
		}

		switch p := ev.GetPayload().(type) {
		case *v1.Event_SessionClosed:
			if closedSeq == 0 {
				closedSeq = seq
			}
		case *v1.Event_ExecutionStarted:
			m := p.ExecutionStarted
			if prev := execMaxEpoch[m.GetExecId()]; prev > 0 && m.GetExecEpoch() > prev {
				execTakeovers[m.GetExecId()]++
			}
			if m.GetExecEpoch() > execMaxEpoch[m.GetExecId()] {
				execMaxEpoch[m.GetExecId()] = m.GetExecEpoch()
			}
		case *v1.Event_ExecutionSuspended:
			m := p.ExecutionSuspended
			report.ConstraintAndDigestAudit.SuspendedEventsWithCodes = append(
				report.ConstraintAndDigestAudit.SuspendedEventsWithCodes,
				SuspendedCodeEntry{Seq: seq, ExecID: m.GetExecId(), ExecEpoch: m.GetExecEpoch(), Reason: m.GetReason()},
			)
		case *v1.Event_ProposalAccepted:
			m := p.ProposalAccepted
			if filterID != "" && m.GetProposalId() != filterID {
				continue
			}
			var lag uint64
			if seq > 0 && seq-1 >= m.GetConsumedSeq() {
				lag = seq - 1 - m.GetConsumedSeq()
			}
			report.BarrierDiagnostics = append(report.BarrierDiagnostics, BarrierDiagnostic{
				ProposalID:     m.GetProposalId(),
				ProposalSHA256: m.GetProposalSha256(),
				ExecID:         m.GetExecId(),
				Seq:            seq,
				Epoch:          m.GetExecEpoch(),
				StateRev:       m.GetStateRev(),
				ConsumedSeq:    m.GetConsumedSeq(),
				UnconsumedLag:  lag,
				ControlKind:    strings.TrimPrefix(m.GetControlKind().String(), "EXECUTION_CONTROL_KIND_"),
				FailureCode:    m.GetFailureCode(),
				WaitEffectIDs:  m.GetWaitEffectIds(),
				EpochTakeovers: execTakeovers[m.GetExecId()],
			})
		case *v1.Event_EffectCancelRequested:
			m := p.EffectCancelRequested
			if m.GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT || (filterID != "" && m.GetProposalId() != filterID) {
				continue
			}
			report.BlockedOutputs = append(report.BlockedOutputs, BlockedOutputDiagnostic{
				Seq:              seq,
				ExecID:           m.GetExecId(),
				ExecEpoch:        m.GetExecEpoch(),
				ProposalID:       m.GetProposalId(),
				EffectID:         m.GetEffectId(),
				Reason:           m.GetReason(),
				RedactedLabelIDs: m.GetLabels(),
			})
		case *v1.Event_ApprovalRequested:
			report.ConstraintAndDigestAudit.ApprovalsRequested++
		case *v1.Event_ApprovalDecided:
			if p.ApprovalDecided.GetApproved() {
				report.ConstraintAndDigestAudit.ApprovalsApproved++
			} else {
				report.ConstraintAndDigestAudit.ApprovalsDenied++
			}
		case *v1.Event_EffectDispatched:
			m := p.EffectDispatched
			if m.GetParamsSha256() != "" {
				report.ConstraintAndDigestAudit.DispatchesWithParamsSHA++
			}
			if m.GetProjectionSha256() != "" {
				report.ConstraintAndDigestAudit.DispatchesWithProjSHA++
			}
			tr := effMap[m.GetEffectId()]
			if tr == nil {
				tr = &effTrack{entry: EffectReconciliationEntry{EffectID: m.GetEffectId(), Outcome: "PENDING"}, order: len(effOrder)}
				effMap[m.GetEffectId()] = tr
				effOrder = append(effOrder, m.GetEffectId())
			}
			tr.entry.Deliveries++
			if m.GetDispatchEpoch() > tr.entry.MaxDispatchEpoch {
				tr.entry.MaxDispatchEpoch = m.GetDispatchEpoch()
			}
			if m.GetCapabilityId() != "" {
				tr.entry.CapabilityID = m.GetCapabilityId()
			}
			if m.GetApprovalProofId() != "" {
				tr.entry.ApprovalProofID = m.GetApprovalProofId()
			}
			if m.GetParamsSha256() != "" {
				tr.entry.HasParamsSHA256 = true
			}
			if m.GetProjectionSha256() != "" {
				tr.entry.HasProjSHA256 = true
			}
		case *v1.Event_EffectEvidenceRecorded:
			m := p.EffectEvidenceRecorded
			if m.GetEvidenceSha256() != "" {
				report.ConstraintAndDigestAudit.EvidencesWithSHA++
			} else {
				report.ConstraintAndDigestAudit.EvidencesMissingSHA++
			}
			tr := effMap[m.GetEffectId()]
			if tr == nil {
				tr = &effTrack{entry: EffectReconciliationEntry{EffectID: m.GetEffectId()}, order: len(effOrder)}
				effMap[m.GetEffectId()] = tr
				effOrder = append(effOrder, m.GetEffectId())
			}
			tr.entry.Outcome = strings.TrimPrefix(m.GetOutcomeKnowledge().String(), "OUTCOME_KNOWLEDGE_")
			if m.GetCancelDisposition() != v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED &&
				m.GetCancelDisposition() != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
				tr.entry.CancelDisposition = strings.TrimPrefix(m.GetCancelDisposition().String(), "CANCEL_DISPOSITION_")
			}
			if m.GetDispatchEpoch() > tr.entry.MaxDispatchEpoch {
				tr.entry.MaxDispatchEpoch = m.GetDispatchEpoch()
			}
			if m.GetEvidenceSha256() != "" {
				tr.entry.HasEvidenceSHA256 = true
			}
			if closedSeq > 0 && seq > closedSeq {
				tr.entry.AfterClose = true
			}
		}
	}

	for _, id := range effOrder {
		e := effMap[id].entry
		needsAttention := e.Outcome == "UNKNOWN" ||
			e.Outcome == "CONFLICTED_REVIEW" ||
			e.Outcome == "FAILED_CONFIRMED" ||
			e.Deliveries > 1 ||
			e.MaxDispatchEpoch > 1 ||
			e.CancelDisposition != "" ||
			e.AfterClose
		if needsAttention {
			report.EffectReconciliations = append(report.EffectReconciliations, e)
		}
	}
	return report
}

// RenderExplain 将零 PII 诊断报告渲染为简洁可读的终端文本。
func RenderExplain(w io.Writer, r ExplainReport) error {
	if _, err := fmt.Fprintf(w, "Explain %s  ·  %d events  ·  seq=%d..%d\n", r.SessionID, r.EventCount, r.SeqRange[0], r.SeqRange[1]); err != nil {
		return err
	}
	if r.ProposalFilter != "" {
		if _, err := fmt.Fprintf(w, "Filter  ·  proposal=%s\n", r.ProposalFilter); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "Evidence  ·  %s\n", r.EvidenceScope); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "\nBarrier diagnostics (%d)\n", len(r.BarrierDiagnostics)); err != nil {
		return err
	}
	for _, b := range r.BarrierDiagnostics {
		if _, err := fmt.Fprintf(w, "  seq=%d exec=%s prop=%s epoch=%d rev=%d consumed=%d lag=%d control=%s",
			b.Seq, shortAuditID(b.ExecID), shortAuditID(b.ProposalID), b.Epoch, b.StateRev, b.ConsumedSeq, b.UnconsumedLag, b.ControlKind); err != nil {
			return err
		}
		if b.FailureCode != "" {
			if _, err := fmt.Fprintf(w, " failure_code=%s", b.FailureCode); err != nil {
				return err
			}
		}
		if b.EpochTakeovers > 0 {
			if _, err := fmt.Fprintf(w, " takeovers=%d", b.EpochTakeovers); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintln(w); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "\nBlocked outputs (%d)\n", len(r.BlockedOutputs)); err != nil {
		return err
	}
	for _, b := range r.BlockedOutputs {
		if _, err := fmt.Fprintf(w, "  seq=%d exec=%s prop=%s eff=%s reason=%s labels=%d\n",
			b.Seq, shortAuditID(b.ExecID), shortAuditID(b.ProposalID), shortAuditID(b.EffectID), b.Reason, len(b.RedactedLabelIDs)); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "\nEffect reconciliations (%d)\n", len(r.EffectReconciliations)); err != nil {
		return err
	}
	for _, e := range r.EffectReconciliations {
		if _, err := fmt.Fprintf(w, "  eff=%s outcome=%s deliveries=%d max_epoch=%d after_close=%t cancel=%s\n",
			shortAuditID(e.EffectID), e.Outcome, e.Deliveries, e.MaxDispatchEpoch, e.AfterClose, e.CancelDisposition); err != nil {
			return err
		}
	}
	a := r.ConstraintAndDigestAudit
	_, err := fmt.Fprintf(w, "\nConstraints & digests\n  mandatory=%d approvals(req=%d,ok=%d,deny=%d) params_sha=%d proj_sha=%d evidence_sha(ok=%d,missing=%d)\n",
		len(a.MandatoryConstraints), a.ApprovalsRequested, a.ApprovalsApproved, a.ApprovalsDenied,
		a.DispatchesWithParamsSHA, a.DispatchesWithProjSHA, a.EvidencesWithSHA, a.EvidencesMissingSHA)
	return err
}

func shortAuditID(id string) string {
	if strings.HasPrefix(id, "sha256_") && len(id) > 19 {
		return id[7:19]
	}
	return id
}
