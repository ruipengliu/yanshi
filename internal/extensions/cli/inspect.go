package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// SessionReport 是严格零 PII 的会话因果摘要：仅包含受控 ID、状态、代次、修订号、
// 证据指纹与耗时，绝不包含用户原文、工具参数正文、审批摘要或敏感标签值。
type SessionReport struct {
	SessionID    string            `json:"session_id"`
	BusinessLine string            `json:"business_line,omitempty"`
	Target       string            `json:"target,omitempty"`
	SeqRange     [2]uint64         `json:"seq_range"`
	EventCount   int               `json:"event_count"`
	Closed       bool              `json:"closed,omitempty"`
	CloseReason  string            `json:"close_reason,omitempty"`
	Executions   []ExecutionReport `json:"executions"`
}

type ExecutionReport struct {
	ExecID       string           `json:"exec_id"`
	Status       string           `json:"status"`
	MaxEpoch     uint64           `json:"max_epoch"`
	StateRev     uint64           `json:"state_rev"`
	StartSeq     uint64           `json:"start_seq"`
	LastSeq      uint64           `json:"last_seq"`
	DurationMS   int64            `json:"duration_ms,omitempty"`
	FailureCode  string           `json:"failure_code,omitempty"`
	Proposals    []ProposalReport `json:"proposals,omitempty"`
	OrphanEffect []EffectReport   `json:"orphan_effects,omitempty"`
}

type ProposalReport struct {
	ProposalID  string         `json:"proposal_id"`
	Seq         uint64         `json:"seq"`
	Epoch       uint64         `json:"epoch"`
	StateRev    uint64         `json:"state_rev"`
	ConsumedSeq uint64         `json:"consumed_seq"`
	ControlKind string         `json:"control_kind"`
	FailureCode string         `json:"failure_code,omitempty"`
	Effects     []EffectReport `json:"effects,omitempty"`
}

type EffectReport struct {
	EffectID          string `json:"effect_id"`
	AdapterID         string `json:"adapter_id,omitempty"`
	CapabilityVersion string `json:"capability_version,omitempty"`
	Deliveries        uint64 `json:"deliveries,omitempty"`
	DispatchEpoch     uint64 `json:"dispatch_epoch,omitempty"`
	ApprovalState     string `json:"approval_state,omitempty"`
	Outcome           string `json:"outcome"`
	CancelDisposition string `json:"cancel_disposition,omitempty"`
	EvidenceSHA256    string `json:"evidence_sha256,omitempty"`
	BlockedReason     string `json:"blocked_reason,omitempty"`
}

// DecodeEventsJSON 解析来自 GET /v1/sessions/{id}/events 的 {"events":[...]} 响应或纯事件数组 [...] 。
func DecodeEventsJSON(raw []byte) ([]*v1.Event, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, errors.New("empty events input")
	}
	var items []json.RawMessage
	if strings.HasPrefix(trimmed, "[") {
		if err := json.Unmarshal([]byte(trimmed), &items); err != nil {
			return nil, fmt.Errorf("decode events array: %w", err)
		}
	} else {
		var wrapper struct {
			Events []json.RawMessage `json:"events"`
		}
		if err := json.Unmarshal([]byte(trimmed), &wrapper); err != nil {
			return nil, fmt.Errorf("decode events envelope: %w", err)
		}
		items = wrapper.Events
	}
	unmarshaler := protojson.UnmarshalOptions{DiscardUnknown: true}
	out := make([]*v1.Event, 0, len(items))
	for i, item := range items {
		ev := new(v1.Event)
		if err := unmarshaler.Unmarshal(item, ev); err != nil {
			return nil, fmt.Errorf("decode event[%d]: %w", i, err)
		}
		out = append(out, ev)
	}
	return out, nil
}

// BuildSessionReport 从有序会话事件流构造严格零 PII 的因果摘要树。
func BuildSessionReport(events []*v1.Event) SessionReport {
	report := SessionReport{EventCount: len(events)}
	execIdx := map[string]int{}
	propByEffect := map[string][2]int{} // effect_id -> (execIdx, propIdx)
	effectMap := map[string]*EffectReport{}
	execStartTime := map[string]time.Time{}
	execLastTime := map[string]time.Time{}

	ensureExec := func(execID string, seq uint64, t time.Time) int {
		if execID == "" {
			execID = "unknown"
		}
		if idx, ok := execIdx[execID]; ok {
			if seq > report.Executions[idx].LastSeq {
				report.Executions[idx].LastSeq = seq
			}
			if !t.IsZero() {
				execLastTime[execID] = t
			}
			return idx
		}
		idx := len(report.Executions)
		execIdx[execID] = idx
		report.Executions = append(report.Executions, ExecutionReport{
			ExecID:   execID,
			Status:   "running",
			StartSeq: seq,
			LastSeq:  seq,
		})
		if !t.IsZero() {
			execStartTime[execID] = t
			execLastTime[execID] = t
		}
		return idx
	}

	ensureEffect := func(effectID string) *EffectReport {
		if eff, ok := effectMap[effectID]; ok {
			return eff
		}
		eff := &EffectReport{EffectID: effectID, Outcome: "PENDING"}
		effectMap[effectID] = eff
		return eff
	}

	for _, e := range events {
		if e == nil {
			continue
		}
		if report.SessionID == "" && e.GetSessionId() != "" {
			report.SessionID = e.GetSessionId()
		}
		seq := e.GetSeq()
		if report.SeqRange[0] == 0 || (seq > 0 && seq < report.SeqRange[0]) {
			report.SeqRange[0] = seq
		}
		if seq > report.SeqRange[1] {
			report.SeqRange[1] = seq
		}
		var ts time.Time
		if e.GetTime() != nil {
			ts = e.GetTime().AsTime()
		}

		switch p := e.GetPayload().(type) {
		case *v1.Event_SessionCreated:
			m := p.SessionCreated
			report.BusinessLine = m.GetBusinessLine()
			if tgt := m.GetTarget(); tgt != nil {
				report.Target = tgt.GetTargetId()
				if tgt.GetVersion() != "" {
					report.Target += "@" + tgt.GetVersion()
				}
			}
		case *v1.Event_TargetSwitched:
			if tgt := p.TargetSwitched.GetTo(); tgt != nil {
				report.Target = tgt.GetTargetId()
				if tgt.GetVersion() != "" {
					report.Target += "@" + tgt.GetVersion()
				}
			}
		case *v1.Event_SessionClosed:
			report.Closed = true
			report.CloseReason = p.SessionClosed.GetReason()
		case *v1.Event_InputAccepted:
			if id := p.InputAccepted.GetExecId(); id != "" {
				ensureExec(id, seq, ts)
			}
		case *v1.Event_ExecutionStarted:
			m := p.ExecutionStarted
			idx := ensureExec(m.GetExecId(), seq, ts)
			if m.GetExecEpoch() > report.Executions[idx].MaxEpoch {
				report.Executions[idx].MaxEpoch = m.GetExecEpoch()
			}
		case *v1.Event_ExecutionInterrupted:
			idx := ensureExec(p.ExecutionInterrupted.GetExecId(), seq, ts)
			report.Executions[idx].Status = "interrupted"
		case *v1.Event_ProposalAccepted:
			m := p.ProposalAccepted
			idx := ensureExec(m.GetExecId(), seq, ts)
			ex := &report.Executions[idx]
			if m.GetExecEpoch() > ex.MaxEpoch {
				ex.MaxEpoch = m.GetExecEpoch()
			}
			if m.GetStateRev() > ex.StateRev {
				ex.StateRev = m.GetStateRev()
			}
			ctrl := shortControlKind(m.GetControlKind())
			switch m.GetControlKind() {
			case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
				ex.Status = "done"
			case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
				ex.Status = "failed"
				ex.FailureCode = m.GetFailureCode()
			case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER:
				ex.Status = "waiting"
			}
			pIdx := len(ex.Proposals)
			ex.Proposals = append(ex.Proposals, ProposalReport{
				ProposalID:  m.GetProposalId(),
				Seq:         seq,
				Epoch:       m.GetExecEpoch(),
				StateRev:    m.GetStateRev(),
				ConsumedSeq: m.GetConsumedSeq(),
				ControlKind: ctrl,
				FailureCode: m.GetFailureCode(),
			})
			for _, eid := range m.GetEffectIds() {
				ensureEffect(eid)
				propByEffect[eid] = [2]int{idx, pIdx}
			}
		case *v1.Event_ApprovalRequested:
			m := p.ApprovalRequested
			eff := ensureEffect(m.GetEffectId())
			eff.ApprovalState = "requested"
		case *v1.Event_ApprovalDecided:
			m := p.ApprovalDecided
			eff := ensureEffect(m.GetEffectId())
			if m.GetApproved() {
				eff.ApprovalState = "approved"
			} else {
				eff.ApprovalState = "denied"
			}
		case *v1.Event_EffectDispatched:
			m := p.EffectDispatched
			eff := ensureEffect(m.GetEffectId())
			eff.AdapterID = m.GetAdapterId()
			eff.CapabilityVersion = m.GetCapabilityVersion()
			if m.GetDeliveryNo() > eff.Deliveries {
				eff.Deliveries = m.GetDeliveryNo()
			}
			if m.GetDispatchEpoch() > eff.DispatchEpoch {
				eff.DispatchEpoch = m.GetDispatchEpoch()
			}
		case *v1.Event_EffectCancelRequested:
			eff := ensureEffect(p.EffectCancelRequested.GetEffectId())
			if eff.CancelDisposition == "" {
				eff.CancelDisposition = "CANCEL_REQUESTED"
			}
		case *v1.Event_EffectEvidenceRecorded:
			m := p.EffectEvidenceRecorded
			eff := ensureEffect(m.GetEffectId())
			eff.Outcome = shortOutcome(m.GetOutcomeKnowledge())
			if cd := shortCancel(m.GetCancelDisposition()); cd != "" && cd != "NONE" && cd != "UNSPECIFIED" {
				eff.CancelDisposition = cd
			}
			if m.GetEvidenceSha256() != "" {
				eff.EvidenceSHA256 = m.GetEvidenceSha256()
			}
		case *v1.Event_OutputDelivered:
			m := p.OutputDelivered
			if m.GetExecId() != "" {
				ensureExec(m.GetExecId(), seq, ts)
			}
			eff := ensureEffect(m.GetEffectId())
			eff.AdapterID = "output"
			eff.Outcome = "SUCCEEDED"
		case *v1.Event_OutputBlocked:
			m := p.OutputBlocked
			if m.GetExecId() != "" {
				ensureExec(m.GetExecId(), seq, ts)
			}
			eff := ensureEffect(m.GetEffectId())
			eff.AdapterID = "output"
			eff.Outcome = "BLOCKED"
			eff.BlockedReason = m.GetReason()
		}
	}

	attached := map[string]bool{}
	for eid, loc := range propByEffect {
		if eff, ok := effectMap[eid]; ok {
			report.Executions[loc[0]].Proposals[loc[1]].Effects = append(
				report.Executions[loc[0]].Proposals[loc[1]].Effects, *eff,
			)
			attached[eid] = true
		}
	}
	for i := range report.Executions {
		ex := &report.Executions[i]
		if start, ok := execStartTime[ex.ExecID]; ok {
			if end, ok2 := execLastTime[ex.ExecID]; ok2 && !end.Before(start) {
				ex.DurationMS = end.Sub(start).Milliseconds()
			}
		}
	}
	if len(report.Executions) > 0 {
		for eid, eff := range effectMap {
			if !attached[eid] {
				report.Executions[len(report.Executions)-1].OrphanEffect = append(
					report.Executions[len(report.Executions)-1].OrphanEffect, *eff,
				)
			}
		}
	}
	return report
}

// RenderSessionReport 以人类可读的树状视图输出零 PII 因果报告。
func RenderSessionReport(w io.Writer, r SessionReport) error {
	header := fmt.Sprintf("session %s", r.SessionID)
	if r.BusinessLine != "" {
		header += " bl=" + r.BusinessLine
	}
	if r.Target != "" {
		header += " target=" + r.Target
	}
	header += fmt.Sprintf(" seq=%d..%d events=%d", r.SeqRange[0], r.SeqRange[1], r.EventCount)
	if r.Closed {
		header += " [closed]"
		if r.CloseReason != "" {
			header += "(" + r.CloseReason + ")"
		}
	}
	if _, err := fmt.Fprintln(w, header); err != nil {
		return err
	}
	for i, ex := range r.Executions {
		branch := "├─"
		childPrefix := "│  "
		if i == len(r.Executions)-1 {
			branch = "└─"
			childPrefix = "   "
		}
		line := fmt.Sprintf("%s exec %s [%s] epoch=%d rev=%d seq=%d..%d",
			branch, ex.ExecID, ex.Status, ex.MaxEpoch, ex.StateRev, ex.StartSeq, ex.LastSeq)
		if ex.DurationMS > 0 {
			line += fmt.Sprintf(" duration=%dms", ex.DurationMS)
		}
		if ex.FailureCode != "" {
			line += " failure=" + ex.FailureCode
		}
		if _, err := fmt.Fprintln(w, line); err != nil {
			return err
		}
		for j, prop := range ex.Proposals {
			pBranch := "├─"
			pChild := childPrefix + "│  "
			if j == len(ex.Proposals)-1 && len(ex.OrphanEffect) == 0 {
				pBranch = "└─"
				pChild = childPrefix + "   "
			}
			pLine := fmt.Sprintf("%s%s proposal %s seq=%d rev=%d consumed=%d control=%s",
				childPrefix, pBranch, prop.ProposalID, prop.Seq, prop.StateRev, prop.ConsumedSeq, prop.ControlKind)
			if prop.FailureCode != "" {
				pLine += " failure=" + prop.FailureCode
			}
			if _, err := fmt.Fprintln(w, pLine); err != nil {
				return err
			}
			for k, eff := range prop.Effects {
				eBranch := "├─"
				if k == len(prop.Effects)-1 {
					eBranch = "└─"
				}
				if _, err := fmt.Fprintln(w, formatEffectLine(pChild+eBranch+" ", eff)); err != nil {
					return err
				}
			}
		}
		for k, eff := range ex.OrphanEffect {
			eBranch := "├─"
			if k == len(ex.OrphanEffect)-1 {
				eBranch = "└─"
			}
			if _, err := fmt.Fprintln(w, formatEffectLine(childPrefix+eBranch+" ", eff)); err != nil {
				return err
			}
		}
	}
	return nil
}

func formatEffectLine(prefix string, eff EffectReport) string {
	var b strings.Builder
	b.WriteString(prefix)
	b.WriteString("effect ")
	b.WriteString(eff.EffectID)
	if eff.AdapterID != "" {
		b.WriteString(" adapter=")
		b.WriteString(eff.AdapterID)
	}
	b.WriteString(" outcome=")
	b.WriteString(eff.Outcome)
	if eff.Deliveries > 0 {
		fmt.Fprintf(&b, " deliveries=%d epoch=%d", eff.Deliveries, eff.DispatchEpoch)
	}
	if eff.ApprovalState != "" {
		b.WriteString(" approval=")
		b.WriteString(eff.ApprovalState)
	}
	if eff.CancelDisposition != "" {
		b.WriteString(" cancel=")
		b.WriteString(eff.CancelDisposition)
	}
	if eff.BlockedReason != "" {
		b.WriteString(" reason=")
		b.WriteString(eff.BlockedReason)
	}
	if eff.EvidenceSHA256 != "" {
		fp := eff.EvidenceSHA256
		if len(fp) > 12 {
			fp = fp[:12]
		}
		b.WriteString(" evidence=sha256:")
		b.WriteString(fp)
	}
	return b.String()
}

func shortControlKind(k v1.ExecutionControlKind) string {
	return strings.TrimPrefix(k.String(), "EXECUTION_CONTROL_KIND_")
}

func shortOutcome(k v1.OutcomeKnowledge) string {
	return strings.TrimPrefix(k.String(), "OUTCOME_KNOWLEDGE_")
}

func shortCancel(k v1.CancelDisposition) string {
	return strings.TrimPrefix(k.String(), "CANCEL_DISPOSITION_")
}
