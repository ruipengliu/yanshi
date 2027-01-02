package service

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func executionAborted(s session.ExecutionStatus) bool {
	switch s {
	case session.ExecutionFailed, session.ExecutionInterrupted, session.ExecutionClosed:
		return true
	}
	return false
}

// DeliverPendingOutput 尝试派发当前 Execution 名下一个处于 pending 的内置 OUTPUT 效果。
// 返回更新后的投影及 handled=true 表示本步已处理（完成派发、已拦截、或同步了并发冲突后的新状态）。
func (s *Service) DeliverPendingOutput(ctx context.Context, st *session.State, execID string) (*session.State, bool, error) {
	if s == nil || s.Effects == nil || s.Store == nil || st == nil {
		return st, false, nil
	}
	exec := st.Executions.Get(execID)
	if exec == nil {
		return st, false, nil
	}
	for _, effectID := range exec.PendingEffectIDs(st) {
		row, err := s.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: effectID})
		if errors.Is(err, effect.ErrNotFound) {
			continue
		}
		if err != nil {
			return st, false, err
		}
		if row.AdapterID != effect.OutputAdapterID {
			continue
		}
		beforeSeq := st.Seq
		nextSt, _, err := s.DeliverOutputWithState(ctx, st, row)
		if errors.Is(err, ErrConflict) {
			synced := st.Clone()
			if syncErr := s.Store.Sync(ctx, synced); syncErr != nil {
				return st, false, syncErr
			}
			if synced.Seq > beforeSeq {
				return synced, true, nil
			}
			return synced, false, err
		}
		return nextSt, err == nil, err
	}
	return st, false, nil
}

// DeliverOutputEffect 对 EFFECT_KIND_OUTPUT 执行写前安全投影校验、披露撤回复查与内容安全审核；
// 审核通过后同事务原子提交携带 OutputDisclosure 的 EffectDispatched 与 EffectEvidenceRecorded。
// 审核拦截时严禁改写原文，直接阻断派发并原子落盘输出取消（EffectCancelRequested）+ Execution FAIL ProposalAccepted。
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
	_, _, err = s.DeliverOutputWithState(ctx, st, row)
	return err
}

// DeliverOutputWithState 复用已读取的会话投影和效果记录避免多次重载与重复 Get，并显式返回最新投影与提交的事件。
func (s *Service) DeliverOutputWithState(ctx context.Context, st *session.State, row effect.Effect) (*session.State, []*v1.Event, error) {
	if !s.canWriteEffects() {
		return st, nil, ErrExecutionConfiguration
	}
	if st == nil || st.Created == nil || row.SessionID != st.SessionID || row.EffectID == "" {
		return st, nil, ErrInvalid
	}
	sid, effectID := st.SessionID, row.EffectID
	key := effect.Key{SessionID: sid, EffectID: effectID}
	if row.Key != key {
		return st, nil, ErrInvalid
	}
	exec := st.Executions.Get(row.ExecID)
	if !executionSourceRunOpen(st, exec) || st.EffectStates.Get(effectID).Dispatched {
		return st, nil, nil
	}
	if row.AdapterID != effect.OutputAdapterID || row.OutcomeKnowledge != effect.Pending || row.CancelDisposition != effect.CancelNone {
		return st, nil, nil
	}

	var proj *v1.SafetyProjection
	if len(row.SafetyProjectionProto) > 0 {
		proj = &v1.SafetyProjection{}
		if err := proto.Unmarshal([]byte(row.SafetyProjectionProto), proj); err != nil {
			proj = nil
		}
	}
	if len(row.ParamsJSON) == 0 || proj == nil || len(proj.GetTexts()) == 0 {
		nextSt, err := s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
		if nextSt != nil {
			return nextSt, nil, err
		}
		return st, nil, err
	}
	payloadSHA, err := jcs.ParamsSHA256([]byte(row.ParamsJSON))
	if err != nil || payloadSHA != proj.GetPayloadSha256() {
		nextSt, err := s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
		if nextSt != nil {
			return nextSt, nil, err
		}
		return st, nil, err
	}
	payloadTexts, payloadRefs, ok := core.ExtractOutputDeliverable([]byte(row.ParamsJSON))
	if !ok || !core.SafetyProjectionCoversDeliverable(proj, payloadTexts, payloadRefs) {
		nextSt, err := s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
		if nextSt != nil {
			return nextSt, nil, err
		}
		return st, nil, err
	}
	command := effect.ApprovalInput{
		ApprovalTarget: approvalTarget(st, row, "", 0),
		ParamsJSON:     []byte(row.ParamsJSON),
		Projection:     proj,
	}
	binding, err := s.EffectApproval.Bind(ctx, command)
	if err != nil || binding.ParamsSHA256 != row.ParamsSHA256 || binding.ProjectionSHA256 != row.ProjectionSHA256 {
		nextSt, err := s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
		if nextSt != nil {
			return nextSt, nil, err
		}
		return st, nil, err
	}

	// 派发前在事务外执行披露与统一外部策略评估（StageOutput），复用已读取投影与效果行。
	checkedAt, err := s.evaluateEffectDisclosure(ctx, st, row, effect.OutputAdapterID, command, nil)
	if err != nil {
		if errors.Is(err, policy.ErrCheckUnavailable) {
			return st, nil, err
		}
		if errors.Is(err, policy.ErrDenied) || errors.Is(err, ErrSourceErased) {
			nextSt, berr := s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "policy_denied", nil)
			if nextSt != nil {
				return nextSt, nil, berr
			}
			return st, nil, berr
		}
		return st, nil, err
	}
	for _, ref := range append(slices.Clone(payloadRefs), proj.GetArtifactRefs()...) {
		if ref == "" {
			continue
		}
		if _, err := s.executionArtifact(ctx, sid, ref); err != nil {
			if errors.Is(err, session.ErrGone) {
				return st, nil, err
			}
			nextSt, berr := s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "invalid_safety_projection", nil)
			if nextSt != nil {
				return nextSt, nil, berr
			}
			return st, nil, berr
		}
	}

	latest := st
	for attempt := 0; ; attempt++ {
		if latest.Created.GetBusinessLine() != st.Created.GetBusinessLine() || latest.Created.GetEndUser() != st.Created.GetEndUser() {
			return st, nil, ErrConflict
		}
		if attempt > 0 {
			checkedAt, err = s.evaluateEffectDisclosure(ctx, latest, row, effect.OutputAdapterID, command, nil)
			if err != nil {
				if errors.Is(err, policy.ErrCheckUnavailable) {
					return st, nil, err
				}
				if errors.Is(err, policy.ErrDenied) || errors.Is(err, ErrSourceErased) {
					nextSt, berr := s.blockOutputEffect(ctx, sid, effectID, row.ExecID, row.ProposalID, "policy_denied", nil)
					if nextSt != nil {
						return nextSt, nil, berr
					}
					return st, nil, berr
				}
				return st, nil, err
			}
		}
		advanced, committedSt, committedEvents, err := s.commitReviewedOutputWithState(ctx, latest, row, command, checkedAt)
		if err != nil || advanced == nil {
			if err == nil && committedSt != nil {
				return committedSt, committedEvents, nil
			}
			return st, committedEvents, err
		}
		// 仅对内容固定的纯文本在本次调用内再试一次。附件需要重新解析元数据，
		// 或持续有写入时，把重试交还 Worker，避免占住其他会话的时间。
		if attempt != 0 || len(payloadRefs) != 0 || len(proj.GetArtifactRefs()) != 0 {
			return st, nil, ErrConflict
		}
		latest = advanced
	}
}

// commitReviewedOutputWithState 返回非空 advanced 时没有写入。调用者必须在事务外按新投影重新核对披露权限。
// 使用标准 EffectMutation.Apply 提交，由后端在行锁内完成 CAS 与回执合并写入。
func (s *Service) commitReviewedOutputWithState(ctx context.Context, knownSt *session.State, row effect.Effect, command effect.ApprovalInput, checkedAt uint64) (*session.State, *session.State, []*v1.Event, error) {
	sid, effectID := row.SessionID, row.EffectID
	var advanced *session.State
	updatedSt, committedEvents, err := s.updateExecutionWithState(ctx, sid, knownSt, func(ctx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
		advanced = nil
		curExec := st.Executions.Get(row.ExecID)
		if st.Seq < checkedAt || !executionSourceRunOpen(st, curExec) {
			return txPlan{}, ErrConflict
		}
		track, ok := st.EffectStates.Lookup(effectID)
		if !ok || track.Dispatched || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return txPlan{}, ErrConflict
		}
		if st.Seq > checkedAt {
			advanced = st
			return txPlan{}, nil
		}
		if row.ProposalID == "" || row.DispatchStage != effect.Ready {
			return txPlan{}, ErrInvalid
		}
		command.ApprovalTarget = approvalTarget(st, row, row.ApprovalApprover, row.ApprovalRevocationEpoch)
		verified, _, err := s.authorizeEffectDispatchPlan(ctx, view, row, command, ApprovalProofFromEffect(row))
		if err != nil {
			return txPlan{}, err
		}
		receiptID := "output:" + effectID
		now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
		sent, rcpt, err := effect.ApplyCompleteOutput(row, verified, receiptID, now)
		if err != nil {
			return txPlan{}, err
		}
		factID, err := executionID("fact", sid, effectID, receiptID)
		if err != nil {
			return txPlan{}, err
		}
		dec, err := core.PlanReviewedOutput(st, curExec, effectRecord(sent), factID, receiptID, []byte(row.ParamsJSON), command.Projection)
		if err != nil {
			if errors.Is(err, core.ErrInvalid) {
				return txPlan{}, effect.ErrInvalid
			}
			return txPlan{}, err
		}
		return txPlan{
			Decision: session.DecisionFromCore(dec),
			Effects: []storage.EffectMutation{{
				EffectID: effectID,
				Apply: func(e *storage.Effect, put storage.PutEffectReceipt) error {
					if *e != row {
						return effect.ErrConflict
					}
					inserted, err := put(receiptID, rcpt, now)
					if err != nil {
						if errors.Is(err, storage.ErrConflict) {
							return effect.ErrConflict
						}
						return err
					}
					if !inserted {
						return effect.ErrConflict
					}
					*e = sent
					return nil
				},
			}},
		}, nil
	})
	if errors.Is(err, effect.ErrConflict) || errors.Is(err, storage.ErrConflict) {
		err = ErrConflict
	}
	return advanced, updatedSt, committedEvents, err
}

func (s *Service) blockOutputEffect(ctx context.Context, sid, effectID, execID, proposalID, reason string, labels []string) (*session.State, error) {
	updatedSt, _, err := s.updateExecutionWithState(ctx, sid, nil, func(ctx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
		exec := st.Executions.Get(execID)
		if !executionSourceRunOpen(st, exec) {
			return txPlan{}, ErrConflict
		}
		track, ok := st.EffectStates.Lookup(effectID)
		if !ok || track.Dispatched || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return txPlan{}, ErrConflict
		}
		cur, err := view.GetEffect(ctx, effectID)
		if err != nil {
			return txPlan{}, err
		}
		now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
		row := cur
		effect.ApplyRequestCancel(&row, now)
		if row.CancelDisposition != effect.CancelledBeforeDispatch || row.OutcomeKnowledge != effect.FailedConfirmed {
			return txPlan{}, ErrConflict
		}
		if row.ExecID != execID || row.ProposalID != proposalID || row.AdapterID != effect.OutputAdapterID {
			return txPlan{}, ErrConflict
		}
		cancelMut := func(id string) storage.EffectMutation {
			return storage.EffectMutation{
				EffectID: id,
				Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
					at := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
					before := *e
					effect.ApplyRequestCancel(e, at)
					if e.CancelDisposition != effect.CancelledBeforeDispatch {
						return ErrConflict
					}
					if *e != before {
						e.UpdatedAt = at
					}
					return nil
				},
			}
		}
		muts := []storage.EffectMutation{cancelMut(effectID)}
		cancelled := []string{effectID}
		// 混合正文和工具的提案若在交付时被拒绝，不能留下仍可派发的兄弟调用。
		for _, id := range exec.PendingEffectIDs(st) {
			if id == effectID || st.EffectStates.Get(id).Dispatched {
				continue
			}
			sibling, err := view.GetEffect(ctx, id)
			if err != nil {
				return txPlan{}, err
			}
			if sibling.ProposalID != proposalID || sibling.AdapterID != effect.CapabilityAdapterID {
				continue
			}
			stopped := sibling
			effect.ApplyRequestCancel(&stopped, now)
			if stopped.CancelDisposition != effect.CancelledBeforeDispatch {
				return txPlan{}, ErrConflict
			}
			muts = append(muts, cancelMut(id))
			cancelled = append(cancelled, id)
		}
		return txPlan{
			Decision: session.DecisionFromCore(core.PlanBlockedOutput(st, exec, effectID, proposalID, reason, labels, cancelled)),
			Effects:  muts,
		}, nil
	})
	return updatedSt, err
}
