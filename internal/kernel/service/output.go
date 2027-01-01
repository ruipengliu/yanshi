package service

import (
	"context"
	"errors"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
)

func executionAborted(s session.ExecutionStatus) bool {
	switch s {
	case session.ExecutionFailed, session.ExecutionInterrupted, session.ExecutionClosed:
		return true
	}
	return false
}

// DeliverPendingOutput 尝试派发当前 Execution 名下一个处于 pending 的内置 OUTPUT 效果。
// 返回 handled=true 表示本步已处理（完成派发、已拦截、或同步了并发冲突后的新状态）。
func (s *Service) DeliverPendingOutput(ctx context.Context, st *session.State, execID string) (bool, error) {
	if s == nil || s.Effects == nil || s.Store == nil || st == nil {
		return false, nil
	}
	exec := st.Executions.Get(execID)
	if exec == nil {
		return false, nil
	}
	for _, effectID := range exec.PendingEffectIDs(st) {
		row, err := s.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: effectID})
		if errors.Is(err, effect.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		if row.AdapterID != effect.OutputAdapterID {
			continue
		}
		beforeSeq := st.Seq
		_, err = s.DeliverOutputWithState(ctx, st, row)
		if errors.Is(err, ErrConflict) {
			if syncErr := s.Store.Sync(ctx, st); syncErr != nil {
				return false, syncErr
			}
			if st.Seq > beforeSeq {
				return true, nil
			}
		}
		return err == nil, err
	}
	return false, nil
}

// DeliverOutputEffect 对 EFFECT_KIND_OUTPUT 执行写前安全投影校验、披露撤回复查与内容安全审核；
// 审核通过后同事务原子提交 OutputDelivered（携带 SafetyProjection 与可选 speech_text）。
// 审核拦截时严禁改写原文，直接阻断派发并原子落盘 OutputBlocked + Execution FAIL ProposalAccepted。
func (s *Service) DeliverOutputEffect(ctx context.Context, sid, effectID string) error {
	if !s.canWriteEffects() {
		return ErrExecutionConfiguration
	}
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return err
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return err
	}
	key := effect.Key{SessionID: sid, EffectID: effectID}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	_, err = s.DeliverOutputWithState(ctx, st, row)
	return err
}

// DeliverOutputWithState 复用已读取的会话投影和效果记录避免多次重载与重复 Get，并返回提交的事件。
func (s *Service) DeliverOutputWithState(ctx context.Context, st *session.State, row effect.Effect) ([]*v1.Event, error) {
	if !s.canWriteEffects() {
		return nil, ErrExecutionConfiguration
	}
	if st == nil || st.Created == nil || row.SessionID != st.SessionID || row.EffectID == "" {
		return nil, ErrInvalid
	}
	sid, effectID := st.SessionID, row.EffectID
	key := effect.Key{SessionID: sid, EffectID: effectID}
	if row.Key != key {
		return nil, ErrInvalid
	}
	exec := st.Executions.Get(row.ExecID)
	if !executionSourceRunOpen(st, exec) || st.EffectStates.Get(effectID).Dispatched {
		return nil, nil
	}
	if row.AdapterID != effect.OutputAdapterID || row.OutcomeKnowledge != effect.Pending || row.CancelDisposition != effect.CancelNone {
		return nil, nil
	}

	var proj *v1.SafetyProjection
	if len(row.SafetyProjectionProto) > 0 {
		proj = &v1.SafetyProjection{}
		if err := proto.Unmarshal([]byte(row.SafetyProjectionProto), proj); err != nil {
			proj = nil
		}
	}
	if len(row.ParamsJSON) == 0 || proj == nil || len(proj.GetTexts()) == 0 {
		return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
	}
	payloadSHA, err := jcs.ParamsSHA256([]byte(row.ParamsJSON))
	if err != nil || payloadSHA != proj.GetPayloadSha256() {
		return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
	}
	payloadTexts, payloadRefs, ok := transition.ExtractOutputDeliverable([]byte(row.ParamsJSON))
	if !ok || !transition.SafetyProjectionCoversDeliverable(proj, payloadTexts, payloadRefs) {
		return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
	}
	command := effect.ApprovalInput{
		ApprovalTarget: approvalTarget(st, row, "", 0),
		ParamsJSON:     []byte(row.ParamsJSON),
		Projection:     proj,
	}
	binding, err := s.EffectApproval.Bind(ctx, command)
	if err != nil || binding.ParamsSHA256 != row.ParamsSHA256 || binding.ProjectionSHA256 != row.ProjectionSHA256 {
		return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
	}

	// 派发前在事务外执行披露与统一外部策略评估（StageOutput），复用已读取投影与效果行。
	checkedAt, err := s.evaluateEffectDisclosure(ctx, st, row, effect.OutputAdapterID, command, nil)
	if err != nil {
		if errors.Is(err, policy.ErrCheckUnavailable) {
			return nil, err
		}
		if errors.Is(err, policy.ErrDenied) || errors.Is(err, ErrSourceErased) {
			return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "policy_denied", nil)
		}
		return nil, err
	}
	for _, ref := range append(slices.Clone(payloadRefs), proj.GetArtifactRefs()...) {
		if ref == "" {
			continue
		}
		if _, err := s.executionArtifact(ctx, sid, ref); err != nil {
			if errors.Is(err, session.ErrGone) {
				return nil, err
			}
			return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
		}
	}

	latest := st
	for attempt := 0; ; attempt++ {
		if latest.Created.GetBusinessLine() != st.Created.GetBusinessLine() || latest.Created.GetEndUser() != st.Created.GetEndUser() {
			return nil, ErrConflict
		}
		if attempt > 0 {
			checkedAt, err = s.evaluateEffectDisclosure(ctx, latest, row, effect.OutputAdapterID, command, nil)
			if err != nil {
				if errors.Is(err, policy.ErrCheckUnavailable) {
					return nil, err
				}
				if errors.Is(err, policy.ErrDenied) || errors.Is(err, ErrSourceErased) {
					return nil, s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "policy_denied", nil)
				}
				return nil, err
			}
		}
		advanced, committedSt, committedEvents, err := s.commitReviewedOutputWithState(ctx, latest, row, command, checkedAt)
		if err != nil || advanced == nil {
			if err == nil && committedSt != nil {
				*st = *committedSt
			}
			return committedEvents, err
		}
		// 仅对内容固定的纯文本在本次调用内再试一次。附件需要重新解析元数据，
		// 或持续有写入时，把重试交还 Worker，避免占住其他会话的时间。
		if attempt != 0 || len(payloadRefs) != 0 || len(proj.GetArtifactRefs()) != 0 {
			return nil, ErrConflict
		}
		latest = advanced
	}
}

// commitReviewedOutputWithState 返回非空 advanced 时没有写入。调用者必须在事务外按新投影重新核对披露权限。
func (s *Service) commitReviewedOutputWithState(ctx context.Context, knownSt *session.State, row effect.Effect, command effect.ApprovalInput, checkedAt uint64) (*session.State, *session.State, []*v1.Event, error) {
	sid, effectID := row.SessionID, row.EffectID
	var advanced *session.State
	updatedSt, committedEvents, err := s.updateExecutionWithState(ctx, sid, knownSt, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		advanced = nil
		curExec := st.Executions.Get(row.ExecID)
		if st.Seq < checkedAt || !executionSourceRunOpen(st, curExec) {
			return session.Decision{}, ErrConflict
		}
		track, ok := st.EffectStates.Lookup(effectID)
		if !ok || track.Dispatched || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return session.Decision{}, ErrConflict
		}
		if st.Seq > checkedAt {
			advanced = st
			return session.Decision{}, nil
		}
		if row.ProposalID == "" || row.DispatchStage != effect.Ready {
			return session.Decision{}, ErrInvalid
		}
		command.ApprovalTarget = approvalTarget(st, row, row.ApprovalApprover, row.ApprovalRevocationEpoch)
		verified, err := s.authorizeEffectDispatch(ctx, stores.Effects, row, command, ApprovalProofFromEffect(row))
		if err != nil {
			return session.Decision{}, err
		}
		receiptID := "output:" + effectID
		sent, err := stores.Effects.CompleteOutput(ctx, row, verified, receiptID)
		if errors.Is(err, effect.ErrConflict) {
			return session.Decision{}, ErrConflict
		}
		if err != nil {
			return session.Decision{}, err
		}

		env := transition.ExecutionEnvelope(st, curExec)
		factID, err := executionID("fact", sid, effectID, receiptID)
		if err != nil {
			return session.Decision{}, err
		}
		event, err := dispatchEvent(env, sent)
		if err != nil {
			return session.Decision{}, err
		}
		events := []*v1.Event{event,
			{
				Envelope: env,
				Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
					EffectId: effectID, FactId: factID, ReceiverReceiptId: receiptID,
					DispatchEpoch: event.GetEffectDispatched().GetDispatchEpoch(), OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
					CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
				}},
			},
			{
				Envelope: env,
				Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{
					ExecId: row.ExecID, ProposalId: row.ProposalID, EffectId: effectID,
					ParamsJson: []byte(row.ParamsJSON), SafetyProjection: command.Projection,
				}},
			},
		}
		return session.Decision{Events: events}, nil
	})
	return advanced, updatedSt, committedEvents, err
}

func (s *Service) blockOutputEffect(ctx context.Context, sid, effectID, execID, proposalID, reason string, labels []string) error {
	key := effect.Key{SessionID: sid, EffectID: effectID}
	return s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		exec := st.Executions.Get(execID)
		if !executionSourceRunOpen(st, exec) {
			return session.Decision{}, ErrConflict
		}
		track, ok := st.EffectStates.Lookup(effectID)
		if !ok || track.Dispatched || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return session.Decision{}, ErrConflict
		}
		row, err := stores.Effects.RequestCancel(ctx, key)
		if err != nil {
			return session.Decision{}, err
		}
		if row.CancelDisposition != effect.CancelledBeforeDispatch || row.OutcomeKnowledge != effect.FailedConfirmed {
			return session.Decision{}, ErrConflict
		}
		if row.ExecID != execID || row.ProposalID != proposalID || row.AdapterID != effect.OutputAdapterID {
			return session.Decision{}, ErrConflict
		}
		cancelled := []string{effectID}
		// 混合正文和工具的提案若在交付时被拒绝，不能留下仍可派发的兄弟调用。
		for _, id := range exec.PendingEffectIDs(st) {
			if id == effectID || st.EffectStates.Get(id).Dispatched {
				continue
			}
			siblingKey := effect.Key{SessionID: sid, EffectID: id}
			sibling, err := stores.Effects.Get(ctx, siblingKey)
			if err != nil {
				return session.Decision{}, err
			}
			if sibling.ProposalID != proposalID || sibling.AdapterID != effect.CapabilityAdapterID {
				continue
			}
			stopped, err := stores.Effects.RequestCancel(ctx, siblingKey)
			if err != nil {
				return session.Decision{}, err
			}
			if stopped.CancelDisposition != effect.CancelledBeforeDispatch {
				return session.Decision{}, ErrConflict
			}
			cancelled = append(cancelled, id)
		}
		return transition.PlanBlockedOutput(st, exec, effectID, proposalID, reason, labels, cancelled), nil
	})
}
