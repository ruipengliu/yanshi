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
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
)

// SessionReport 是严格零 PII 的会话因果摘要：仅包含受控 ID、状态、代次、修订号、
// 证据指纹与耗时，绝不包含用户原文、工具参数正文、审批摘要或敏感标签值。
type SessionReport struct {
	EvidenceScope string            `json:"evidence_scope"`
	SessionID     string            `json:"session_id"`
	BusinessLine  string            `json:"business_line,omitempty"`
	Target        string            `json:"target,omitempty"`
	SeqRange      [2]uint64         `json:"seq_range"`
	EventCount    int               `json:"event_count"`
	Closed        bool              `json:"closed,omitempty"`
	Executions    []ExecutionReport `json:"executions"`
}

type ExecutionReport struct {
	// 仅供终端视图定位输入，保持 JSON 报告契约不变。
	inputs       []uint64
	ExecID       string           `json:"exec_id"`
	Status       string           `json:"status"`
	MaxEpoch     uint64           `json:"max_epoch"`
	StateRev     uint64           `json:"state_rev"`
	StartSeq     uint64           `json:"start_seq"`
	LastSeq      uint64           `json:"last_seq"`
	DurationMS   int64            `json:"duration_ms,omitempty"`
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
	Effects     []EffectReport `json:"effects,omitempty"`
}

// EffectFact 保留每次尝试和结果变化的位置，不把后来的确认倒填到先前的未知状态。
type EffectFact struct {
	Seq               uint64 `json:"seq"`
	Kind              string `json:"kind"`
	DeliveryNo        uint64 `json:"delivery_no,omitempty"`
	Epoch             uint64 `json:"dispatch_epoch,omitempty"`
	Outcome           string `json:"outcome,omitempty"`
	EvidenceSHA256    string `json:"evidence_sha256,omitempty"`
	CancelDisposition string `json:"cancel_disposition,omitempty"`
}

type EffectReport struct {
	requestSeq, decisionSeq, outputSeq uint64
	outputState                        string
	Facts                              []EffectFact `json:"facts,omitempty"`
	EffectID                           string       `json:"effect_id"`
	AdapterID                          string       `json:"adapter_id,omitempty"`
	CapabilityVersion                  string       `json:"capability_version,omitempty"`
	Deliveries                         uint64       `json:"deliveries,omitempty"`
	DispatchEpoch                      uint64       `json:"dispatch_epoch,omitempty"`
	ApprovalState                      string       `json:"approval_state,omitempty"`
	Outcome                            string       `json:"outcome"`
	CancelDisposition                  string       `json:"cancel_disposition,omitempty"`
	EvidenceSHA256                     string       `json:"evidence_sha256,omitempty"`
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
			return nil, errors.New("invalid events array")
		}
	} else {
		var wrapper struct {
			Events []json.RawMessage `json:"events"`
		}
		if err := json.Unmarshal([]byte(trimmed), &wrapper); err != nil {
			return nil, errors.New("invalid events envelope")
		}
		items = wrapper.Events
	}
	unmarshaler := protojson.UnmarshalOptions{DiscardUnknown: true}
	out := make([]*v1.Event, 0, len(items))
	for i, item := range items {
		ev := new(v1.Event)
		if err := unmarshaler.Unmarshal(item, ev); err != nil {
			return nil, fmt.Errorf("invalid event at index %d", i)
		}
		out = append(out, ev)
	}
	return out, nil
}

// BuildSessionReport 从有序会话事件流构造严格零 PII 的因果摘要树。
func BuildSessionReport(events []*v1.Event) SessionReport {
	report := SessionReport{EventCount: len(events), EvidenceScope: "unverified"}
	execIdx := map[string]int{}
	propByEffect := map[string][2]int{} // effect_id -> (execIdx, propIdx)
	effectMap := map[string]*EffectReport{}
	var order []string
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
		order = append(order, effectID)
		effectMap[effectID] = eff
		return eff
	}

	for _, e := range events {
		if e == nil {
			continue
		}
		e = feed.Audit(e)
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

		case *v1.Event_InputAccepted:
			if id := p.InputAccepted.GetExecId(); id != "" {
				idx := ensureExec(id, seq, ts)
				report.Executions[idx].inputs = append(report.Executions[idx].inputs, seq)
			}
		case *v1.Event_ExecutionStarted:
			m := p.ExecutionStarted
			idx := ensureExec(m.GetExecId(), seq, ts)
			if m.GetExecEpoch() > report.Executions[idx].MaxEpoch {
				report.Executions[idx].MaxEpoch = m.GetExecEpoch()
			}
			report.Executions[idx].Status = "running"
		case *v1.Event_ExecutionSuspended:
			idx := ensureExec(p.ExecutionSuspended.GetExecId(), seq, ts)
			report.Executions[idx].Status = "waiting"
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
			})
			for _, eid := range m.GetEffectIds() {
				ensureEffect(eid)
				propByEffect[eid] = [2]int{idx, pIdx}
			}
		case *v1.Event_ApprovalRequested:
			m := p.ApprovalRequested
			eff := ensureEffect(m.GetEffectId())
			eff.requestSeq = seq
			eff.ApprovalState = "requested"
		case *v1.Event_ApprovalDecided:
			m := p.ApprovalDecided
			eff := ensureEffect(m.GetEffectId())
			eff.decisionSeq = seq
			if m.GetApproved() {
				eff.ApprovalState = "approved"
			} else {
				eff.ApprovalState = "denied"
			}
		case *v1.Event_EffectDispatched:
			m := p.EffectDispatched
			eff := ensureEffect(m.GetEffectId())
			eff.Facts = append(eff.Facts, EffectFact{Seq: seq, Kind: "dispatch", DeliveryNo: m.GetDeliveryNo(), Epoch: m.GetDispatchEpoch()})
			eff.AdapterID = m.GetAdapterId()
			eff.CapabilityVersion = m.GetCapabilityVersion()
			if m.GetDeliveryNo() > eff.Deliveries {
				eff.Deliveries = m.GetDeliveryNo()
			}
			if m.GetDispatchEpoch() > eff.DispatchEpoch {
				eff.DispatchEpoch = m.GetDispatchEpoch()
			}
			if m.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT || m.GetOutput() != nil {
				if eid := m.GetOutput().GetExecId(); eid != "" {
					ensureExec(eid, seq, ts)
				} else if ref, ok := propByEffect[m.GetEffectId()]; ok {
					ensureExec(report.Executions[ref[0]].ExecID, seq, ts)
				}
				eff.AdapterID = "output"
				eff.outputSeq, eff.outputState = seq, "delivered"
				if eff.Outcome == "" || eff.Outcome == "PENDING" {
					eff.Outcome = "SUCCEEDED"
				}
			}
		case *v1.Event_EffectCancelRequested:
			m := p.EffectCancelRequested
			eff := ensureEffect(m.GetEffectId())
			eff.Facts = append(eff.Facts, EffectFact{Seq: seq, Kind: "cancel_requested"})
			if eff.CancelDisposition == "" {
				eff.CancelDisposition = "CANCEL_REQUESTED"
			}
			if m.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT {
				if m.GetExecId() != "" {
					ensureExec(m.GetExecId(), seq, ts)
				} else if ref, ok := propByEffect[m.GetEffectId()]; ok {
					ensureExec(report.Executions[ref[0]].ExecID, seq, ts)
				}
				eff.AdapterID = "output"
				eff.outputSeq, eff.outputState = seq, "blocked"
				eff.Outcome = "BLOCKED"
			}
		case *v1.Event_EffectEvidenceRecorded:
			m := p.EffectEvidenceRecorded
			eff := ensureEffect(m.GetEffectId())
			eff.Outcome = shortOutcome(m.GetOutcomeKnowledge())
			cd := shortCancel(m.GetCancelDisposition())
			if cd != "" && cd != "NONE" && cd != "UNSPECIFIED" {
				eff.CancelDisposition = cd
			}
			eff.EvidenceSHA256 = m.GetEvidenceSha256()
			eff.Facts = append(eff.Facts, EffectFact{Seq: seq, Kind: "evidence", Epoch: m.GetDispatchEpoch(), Outcome: eff.Outcome, EvidenceSHA256: eff.EvidenceSHA256, CancelDisposition: cd})
		}
	}

	// 按首次出现顺序输出。无法绑定的效果不归到最后一次执行。
	for _, eid := range order {
		eff := effectMap[eid]
		if loc, ok := propByEffect[eid]; ok {
			prop := &report.Executions[loc[0]].Proposals[loc[1]]
			prop.Effects = append(prop.Effects, *eff)
		} else {
			idx := ensureExec("unknown", 0, time.Time{})
			report.Executions[idx].Status = "unknown"
			report.Executions[idx].OrphanEffect = append(report.Executions[idx].OrphanEffect, *eff)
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
	return report
}

// RenderSessionReport 保留完整指纹与既有摘要字段，展开每次派发和证据。
func RenderSessionReport(w io.Writer, r SessionReport) error {
	return renderTree(w, r, false)
}

// RenderInspect 以短指纹展示终端视图。关联始终在截短之前完成。
func RenderInspect(w io.Writer, r SessionReport) error {
	return renderTree(w, r, true)
}

func fingerprint(id string) string {
	id = strings.TrimPrefix(id, "sha256_")
	return id[:min(len(id), 12)]
}

func branch(prefix string, last bool) (string, string) {
	if last {
		return prefix + "└─ ", prefix + "   "
	}
	return prefix + "├─ ", prefix + "│  "
}

func renderTree(w io.Writer, r SessionReport, compact bool) error {
	var b strings.Builder
	if compact {
		fmt.Fprintf(&b, "Session %s  ·  %d events  ·  seq=%d..%d", fingerprint(r.SessionID), r.EventCount, r.SeqRange[0], r.SeqRange[1])
	} else {
		fmt.Fprintf(&b, "session %s", r.SessionID)
		if r.BusinessLine != "" {
			b.WriteString(" bl=" + r.BusinessLine)
		}
		if r.Target != "" {
			b.WriteString(" target=" + r.Target)
		}
		fmt.Fprintf(&b, " seq=%d..%d events=%d", r.SeqRange[0], r.SeqRange[1], r.EventCount)
	}
	if r.Closed {
		b.WriteString(" [closed]")
	}
	b.WriteByte('\n')
	switch r.EvidenceScope {
	case "audit.v1_contiguous", "log_contiguous":
		fmt.Fprintf(&b, "Evidence  ·  %s  ·  contiguous through seq=%d (coverage only)\n", r.EvidenceScope, r.SeqRange[1])
	default:
		b.WriteString("Evidence  ·  unverified  ·  offline coverage may be incomplete\n")
	}
	for i, ex := range r.Executions {
		root, child := branch("", i == len(r.Executions)-1)
		if compact {
			fmt.Fprintf(&b, "%sExecution %s  [%s]  epoch=%d rev=%d", root, fingerprint(ex.ExecID), ex.Status, ex.MaxEpoch, ex.StateRev)
		} else {
			fmt.Fprintf(&b, "%sexec %s [%s] epoch=%d rev=%d seq=%d..%d", root, ex.ExecID, ex.Status, ex.MaxEpoch, ex.StateRev, ex.StartSeq, ex.LastSeq)
		}
		if ex.DurationMS > 0 {
			fmt.Fprintf(&b, " duration=%dms", ex.DurationMS)
		}
		b.WriteByte('\n')
		// 插话可以发生在两次提案之间，按接受序号合并，不归到首个提案。
		inputs, props := ex.inputs, ex.Proposals
		for len(inputs)+len(props) > 0 {
			line, next := branch(child, len(inputs)+len(props)+len(ex.OrphanEffect) == 1)
			if len(inputs) > 0 && (len(props) == 0 || inputs[0] < props[0].Seq) {
				fmt.Fprintf(&b, "%sInput accepted  seq=%d\n", line, inputs[0])
				inputs = inputs[1:]
				continue
			}
			p := props[0]
			props = props[1:]
			if compact {
				fmt.Fprintf(&b, "%sProposal %s  %s  seq=%d consumed=%d\n", line, fingerprint(p.ProposalID), p.ControlKind, p.Seq, p.ConsumedSeq)
			} else {
				fmt.Fprintf(&b, "%sproposal %s seq=%d rev=%d consumed=%d control=%s\n", line, p.ProposalID, p.Seq, p.StateRev, p.ConsumedSeq, p.ControlKind)
			}
			renderEffects(&b, next, p.Effects, compact)
		}
		if len(ex.OrphanEffect) > 0 {
			fmt.Fprintf(&b, "%s└─ Unlinked effects\n", child)
			renderEffects(&b, child+"   ", ex.OrphanEffect, compact)
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func renderEffects(b *strings.Builder, prefix string, effects []EffectReport, compact bool) {
	for i, eff := range effects {
		line, child := branch(prefix, i == len(effects)-1)
		if compact {
			fmt.Fprintf(b, "%sEffect %s\n", line, fingerprint(eff.EffectID))
		} else {
			fmt.Fprintln(b, formatEffectLine(line, eff))
		}
		if eff.requestSeq != 0 {
			fmt.Fprintf(b, "%s├─ Approval requested  seq=%d\n", child, eff.requestSeq)
		}
		if eff.decisionSeq != 0 {
			fmt.Fprintf(b, "%s├─ Approval %s  seq=%d\n", child, eff.ApprovalState, eff.decisionSeq)
		}
		for _, f := range eff.Facts {
			fmt.Fprintf(b, "%s├─ ", child)
			switch f.Kind {
			case "dispatch":
				fmt.Fprintf(b, "Dispatch #%d  epoch=%d", f.DeliveryNo, f.Epoch)
			case "cancel_requested":
				b.WriteString("Cancellation requested")
			case "evidence":
				if f.EvidenceSHA256 != "" {
					fmt.Fprintf(b, "Receipt sha256:%s", fingerprint(f.EvidenceSHA256))
				} else {
					b.WriteString("Evidence")
				}
				fmt.Fprintf(b, "  %s", f.Outcome)
				if f.CancelDisposition != "" && f.CancelDisposition != "NONE" && f.CancelDisposition != "UNSPECIFIED" {
					fmt.Fprintf(b, "  cancel=%s", f.CancelDisposition)
				}
			}
			fmt.Fprintf(b, "  seq=%d\n", f.Seq)
		}
		outcome, _ := branch(child, eff.outputSeq == 0)
		fmt.Fprintf(b, "%sOutcome %s\n", outcome, eff.Outcome)
		if eff.outputSeq != 0 {
			fmt.Fprintf(b, "%s└─ Output %s  seq=%d\n", child, eff.outputState, eff.outputSeq)
		}
	}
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
