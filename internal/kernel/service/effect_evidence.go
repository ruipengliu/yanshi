package service

import (
	"context"
	"errors"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// EffectSessionStatus 复用对账的关闭检查，尝试追踪沿用该次读取的执行身份。
func (s *Service) EffectSessionStatus(ctx context.Context, row effect.Effect) (effect.SessionStatus, error) {
	st, err := s.loadVisible(ctx, row.SessionID)
	if errors.Is(err, session.ErrGone) {
		// 关闭后可以查询允许迟到的回执。注销或删除后不再把账本行交给适配器。
		return effect.SessionStatus{}, errors.Join(effect.ErrDeleted, err)
	}
	if err != nil {
		return effect.SessionStatus{}, err
	}
	status := effect.SessionStatus{Open: st.Closed == nil}
	if exec := st.Executions.Get(row.ExecID); exec != nil {
		status.ExecID, status.BizVersion, status.ExecEpoch = exec.ExecID, exec.BizVersion, exec.ExecEpoch
	}
	return status, nil
}

// RecordEffectEvidence 只接收已认证适配器传入、绑定到现有效果的证据。
func (s *Service) RecordEffectEvidence(ctx context.Context, ev effect.Evidence) error {
	return s.recordEffectEvidenceWithEvents(ctx, ev, nil)
}

func (s *Service) recordEffectEvidenceWithEvents(ctx context.Context, ev effect.Evidence, preEvents []*v1.Event) error {
	_, _, err := s.recordEffectEvidenceWithState(ctx, nil, ev, preEvents)
	return err
}

func (s *Service) recordEffectEvidenceWithState(ctx context.Context, knownSt *session.State, ev effect.Evidence, preEvents []*v1.Event) (_ *session.State, _ []*v1.Event, err error) {
	defer func() {
		// 对账器按效果错误判断已经清理的认领，同时保留服务调用方原有的错误分类。
		switch {
		case errors.Is(err, session.ErrGone):
			err = errors.Join(err, effect.ErrDeleted)
		case errors.Is(err, ErrNotFound):
			err = errors.Join(err, effect.ErrNotFound)
		}
	}()
	if err := s.checkExecutionDeletion(ctx, ev.SessionID); err != nil {
		return nil, nil, err
	}
	span := s.Tracer.Start(tracing.EffectReconcile, tracing.Session(ev.SessionID), tracing.EffectID(ev.EffectID))
	defer func() { span.End(tracing.OutcomeFromError(err)) }()
	updatedSt, committed, err := s.updateExecutionWithState(ctx, ev.SessionID, knownSt, func(ctx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
		prior := st.EffectStates.Get(ev.EffectID)
		if !prior.Dispatched {
			return txPlan{}, effect.ErrTransition
		}
		ev.AfterClose = st.Closed != nil
		// 旧交互账本可能仍标记为可收迟到证据，关闭屏障以已固化的效果类型为准。
		if ev.AfterClose {
			binding, err := effectDisclosureInTx(ctx, s.Store, view, st, ev.EffectID)
			if err != nil {
				return txPlan{}, err
			}
			if binding.Kind == v1.EffectKind_EFFECT_KIND_INTERACTION {
				return txPlan{}, effect.ErrTransition
			}
		}
		cur, err := view.GetEffect(ctx, ev.EffectID)
		if err != nil {
			return txPlan{}, err
		}
		var existingPtr *storage.EffectReceipt
		if existing, found, err := view.GetEffectReceipt(ctx, ev.EffectID, ev.ReceiverReceiptID); err != nil {
			return txPlan{}, err
		} else if found {
			existingPtr = &existing
		}
		now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
		row, _, inserted, err := effect.PreviewEvidence(cur, existingPtr, ev, now)
		if err != nil {
			return txPlan{}, err
		}
		exec := st.Executions.Get(row.ExecID)
		setExecutionTrace(span, exec)
		if !inserted {
			return txPlan{}, nil
		}
		factID, err := executionID("fact", st.SessionID, ev.EffectID, ev.ReceiverReceiptID)
		if err != nil {
			return txPlan{}, err
		}
		dec, err := transition.PlanEffectEvidence(st, exec, prior, row, transition.EvidenceSpec{
			EffectID:          ev.EffectID,
			FactID:            factID,
			ReceiverReceiptID: ev.ReceiverReceiptID,
			EvidenceRef:       ev.EvidenceRef,
			EvidenceSHA256:    ev.EvidenceSHA256,
			EvidenceMediaType: ev.EvidenceMediaType,
			Labels:            ev.Labels,
			Untrusted:         ev.Untrusted,
			AfterClose:        ev.AfterClose,
		}, preEvents)
		if err != nil {
			if errors.Is(err, transition.ErrInvalid) {
				return txPlan{}, effect.ErrInvalid
			}
			return txPlan{}, err
		}
		mut := storage.EffectMutation{
			EffectID: ev.EffectID,
			Apply: func(e *storage.Effect, put storage.PutEffectReceipt) error {
				at := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
				before := *e
				ok, err := effect.ApplyRecordEvidence(e, ev, put, at)
				if err != nil {
					return err
				}
				if !ok {
					return effect.ErrConflict
				}
				if *e != before {
					e.UpdatedAt = at
				}
				return nil
			},
		}
		return txPlan{Decision: dec, Effects: []storage.EffectMutation{mut}}, nil
	})

	return updatedSt, committed, err
}

// FinishUnknownEffect 将对账超时向 Unknown 的状态转移与事件发布/唤醒放进同一个 Session 事务中原子提交；
// 任意一步失败则整事务回滚并保留对账调度以便下轮重试。
func (s *Service) FinishUnknownEffect(ctx context.Context, row effect.Effect, claim int64) (effect.Effect, error) {
	if !s.canWriteEffects() {
		return effect.Effect{}, ErrExecutionConfiguration
	}
	if err := s.checkExecutionDeletion(ctx, row.SessionID); err != nil {
		return effect.Effect{}, err
	}
	var updated effect.Effect
	err := s.updateExecution(ctx, row.SessionID, func(ctx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
		cur, err := view.GetEffect(ctx, row.EffectID)
		if err != nil {
			return txPlan{}, err
		}
		now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
		preview := cur
		if err := effect.ApplyFinishReconcile(&preview, claim, time.Time{}, now); err != nil {
			return txPlan{}, err
		}
		if preview != cur {
			preview.UpdatedAt = now
		}
		updated = preview
		factID, err := executionID("fact", st.SessionID, row.EffectID, "unknown")
		if err != nil {
			return txPlan{}, err
		}
		dec, err := transition.PlanUnknownEffect(st, preview, factID)
		if errors.Is(err, transition.ErrInvalid) {
			return txPlan{}, effect.ErrInvalid
		}
		if err != nil {
			return txPlan{}, err
		}
		mut := storage.EffectMutation{
			EffectID: row.EffectID,
			Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
				at := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
				before := *e
				if err := effect.ApplyFinishReconcile(e, claim, time.Time{}, at); err != nil {
					return err
				}
				if *e != before {
					e.UpdatedAt = at
				}
				updated = *e
				return nil
			},
		}
		return txPlan{Decision: dec, Effects: []storage.EffectMutation{mut}}, nil
	})
	if err != nil {
		switch {
		case errors.Is(err, session.ErrGone):
			return effect.Effect{}, errors.Join(err, effect.ErrDeleted)
		case errors.Is(err, ErrNotFound):
			return effect.Effect{}, errors.Join(err, effect.ErrNotFound)
		default:
			return effect.Effect{}, err
		}
	}
	return updated, nil
}
