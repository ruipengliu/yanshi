package transition

import (
	"bytes"
	"encoding/json"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// EffectKnowledgeToProto 将存储层效果结果枚举映射为协议层 OutcomeKnowledge。
func EffectKnowledgeToProto(outcome storage.EffectOutcomeKnowledge) v1.OutcomeKnowledge {
	switch outcome {
	case storage.EffectPending:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING
	case storage.EffectSucceeded:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
	case storage.EffectFailedConfirmed:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED
	case storage.EffectUnknown:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN
	case storage.EffectConflictedReview:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW
	default:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED
	}
}

// EffectCancellationToProto 将存储层效果取消处置枚举映射为协议层 CancelDisposition。
func EffectCancellationToProto(cancel storage.EffectCancelDisposition) v1.CancelDisposition {
	switch cancel {
	case storage.EffectCancelNone:
		return v1.CancelDisposition_CANCEL_DISPOSITION_NONE
	case storage.EffectCancelRequested:
		return v1.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED
	case storage.EffectCancelledBeforeDispatch:
		return v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH
	case storage.EffectCancellationAcknowledged:
		return v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLATION_ACKNOWLEDGED
	default:
		return v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED
	}
}

// ValidateApprovalDecision 纯校验审批决定的前置条件：
// 会话未关闭、关联执行未终态、尚未派发、超时标志与审批截止时间一致；
// 若已记录完全相同的审批决定，返回 idempotent=true。
func ValidateApprovalDecision(st *session.State, effectID, fallbackExecID string, approve bool, by string, now time.Time) (idempotent bool, approval *v1.ApprovalRequested, err error) {
	if st == nil || st.Closed != nil {
		return false, nil, ErrConflict
	}
	tr := st.EffectStates.Get(effectID)
	a := tr.Approval
	execID := a.GetExecId()
	if execID == "" {
		execID = fallbackExecID
	}
	if exec := st.Executions.Get(execID); exec != nil && exec.Status.Terminal() {
		return false, nil, ErrConflict
	}
	if d := tr.Decision; d != nil && d.GetApproved() == approve && d.GetBy() == by {
		return true, a, nil
	}
	if tr.Dispatched {
		return false, nil, ErrConflict
	}
	expired := !now.Before(a.GetDeadline().AsTime())
	if a == nil || (by == "timeout") != expired {
		return false, nil, ErrConflict
	}
	return false, a, nil
}

// PlanApprovalDecision 构造审批决定的事件批（拒绝或超时时同批追加 EffectCancelRequested）。
func PlanApprovalDecision(st *session.State, approvalExecID, rowExecID, effectID string, approve bool, by string) session.Decision {
	events := []*v1.Event{{Payload: &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{
		ExecId: approvalExecID, EffectId: effectID, Approved: approve, By: by,
	}}}}
	if !approve {
		reason := "approval_denied"
		if by == "timeout" {
			reason = "approval_timeout"
		}
		events = append(events, &v1.Event{
			Envelope: ExecutionEnvelope(st, st.Executions.Get(rowExecID)),
			Payload:  &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: effectID, Reason: reason}},
		})
	}
	return session.Decision{Events: events, Wake: true}
}

// PlanUnknownEffect 构造对账超时收敛到 UNKNOWN 的纯事件决策；
// 会话已关闭、账本未转入 Unknown 或投影中效果已非待定状态时返回空决策。
func PlanUnknownEffect(st *session.State, row storage.Effect, factID string) (session.Decision, error) {
	if st == nil || st.Closed != nil || row.OutcomeKnowledge != storage.EffectUnknown {
		return session.Decision{}, nil
	}
	track := st.EffectStates.Get(row.EffectID)
	if !track.Dispatched || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
		return session.Decision{}, nil
	}
	cancel := EffectCancellationToProto(row.CancelDisposition)
	if cancel == v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
		cancel = v1.CancelDisposition_CANCEL_DISPOSITION_NONE
	}
	if row.DispatchEpoch < 0 {
		return session.Decision{}, ErrInvalid
	}
	return session.Decision{
		Events: []*v1.Event{{
			Envelope: ExecutionEnvelope(st, st.Executions.Get(row.ExecID)),
			Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId:          row.EffectID,
				FactId:            factID,
				ReceiverReceiptId: "reconcile:unknown",
				DispatchEpoch:     uint64(row.DispatchEpoch),
				OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
				CancelDisposition: cancel,
			}},
		}},
		Wake: true,
	}, nil
}

// PlanBlockedOutput 构造输出效果被策略或投影校验拦截时的原子事件批：
// 取消本输出及同提案兄弟未派发效果、中止活跃执行、追加 OutputBlocked。
func PlanBlockedOutput(st *session.State, exec *session.Execution, effectID, proposalID, reason string, labels []string, cancelled []string) session.Decision {
	env := ExecutionEnvelope(st, exec)
	events := make([]*v1.Event, 0, len(cancelled)+2)
	for _, id := range cancelled {
		events = append(events, &v1.Event{
			Envelope: env,
			Payload:  &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: id, Reason: reason}},
		})
	}
	if exec != nil && (exec.Active || exec.Status == session.ExecutionDone) {
		events = append(events, &v1.Event{
			Envelope: env,
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId:      exec.ExecID,
				ExecEpoch:   exec.ExecEpoch,
				ProposalId:  "sys:" + reason + ":" + exec.ExecID + ":" + strconv.FormatUint(exec.StateRev, 10),
				StateRev:    exec.StateRev + 1,
				ConsumedSeq: exec.ConsumedSeq,
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
				FailureCode: reason,
			}},
		})
	}
	if exec != nil {
		events = append(events, &v1.Event{
			Envelope: env,
			Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
				ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, ProposalId: proposalID, EffectId: effectID, Reason: reason, Labels: labels,
			}},
		})
	}
	return session.Decision{Events: events}
}

// ExtractOutputDeliverable 严格解析输出参数 JSON，按确定性键序收集全部文本与 artifact:// 引用。
func ExtractOutputDeliverable(paramsJSON []byte) (texts []string, refs []string, ok bool) {
	if len(bytes.TrimSpace(paramsJSON)) == 0 {
		return nil, nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(paramsJSON))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, nil, false
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, nil, false
	}
	collectOutputValues(root, &texts, &refs)
	return texts, refs, true
}

func collectOutputValues(v any, texts *[]string, refs *[]string) {
	switch x := v.(type) {
	case string:
		if x == "" {
			return
		}
		if strings.HasPrefix(x, storage.ArtifactURIScheme) {
			*refs = append(*refs, x)
			return
		}
		*texts = append(*texts, x)
	case []any:
		for _, item := range x {
			collectOutputValues(item, texts, refs)
		}
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			collectOutputValues(x[k], texts, refs)
		}
	}
}

// SafetyProjectionCoversDeliverable 校验安全投影是否完整覆盖载荷中的所有文本与工件引用。
func SafetyProjectionCoversDeliverable(proj *v1.SafetyProjection, payloadTexts, payloadRefs []string) bool {
	if proj == nil {
		return false
	}
	projTexts := make(map[string]bool, len(proj.GetTexts()))
	for _, t := range proj.GetTexts() {
		projTexts[t] = true
	}
	joinedProj := strings.Join(proj.GetTexts(), "\n")
	for _, t := range payloadTexts {
		if !projTexts[t] && !strings.Contains(joinedProj, t) {
			return false
		}
	}
	projRefs := make(map[string]bool, len(proj.GetArtifactRefs()))
	for _, ref := range proj.GetArtifactRefs() {
		projRefs[ref] = true
	}
	for _, ref := range payloadRefs {
		if !projRefs[ref] {
			return false
		}
	}
	return true
}

// ResponderAllowed 判定 responder 是否属于交互允许的应答范围。
func ResponderAllowed(scope []string, user, responder string) bool {
	return responder != "" && (len(scope) == 0 || slices.Contains(scope, responder) ||
		(user != "" && strings.HasPrefix(responder, user+"/") && slices.Contains(scope, user)))
}

// InteractionSourceOpen 判定发起交互的执行来源是否仍有效（未被重答撤销）。
func InteractionSourceOpen(st *session.State, execID string) bool {
	if st == nil {
		return false
	}
	if execID == "" {
		return true
	}
	if st.SupersededExecs[execID] {
		return false
	}
	if exec := st.Executions.Get(execID); exec != nil {
		return ExecutionSourceRunOpen(st, exec)
	}
	return true
}
