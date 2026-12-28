package service

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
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

func (s *Service) recordEffectEvidenceWithEvents(ctx context.Context, ev effect.Evidence, preEvents []*v2.Event) error {
	_, _, err := s.recordEffectEvidenceWithState(ctx, nil, ev, preEvents)
	return err
}

func (s *Service) recordEffectEvidenceWithState(ctx context.Context, knownSt *session.State, ev effect.Evidence, preEvents []*v2.Event) (_ *session.State, _ []*v2.Event, err error) {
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
	defer func() { span.End(model.TraceOutcome(err)) }()
	var budget effectSettlement
	updatedSt, committed, err := s.updateExecutionWithState(ctx, ev.SessionID, knownSt, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		budget = effectSettlement{}
		prior := st.EffectStates.Get(ev.EffectID)
		if !prior.Dispatched {
			return session.Decision{}, effect.ErrTransition
		}
		ev.AfterClose = st.Closed != nil
		// 旧交互账本可能仍标记为可收迟到证据，关闭屏障以已固化的效果类型为准。
		if ev.AfterClose {
			binding, err := effectDisclosure(ctx, stores.Store, st, ev.EffectID)
			if err != nil {
				return session.Decision{}, err
			}
			if binding.Kind == v2.EffectKind_EFFECT_KIND_INTERACTION {
				return session.Decision{}, effect.ErrTransition
			}
		}
		row, inserted, err := stores.Effects.RecordEvidence(ctx, ev)
		if err != nil {
			return session.Decision{}, err
		}
		exec := st.Executions.Get(row.ExecID)
		setExecutionTrace(span, exec)
		if err := budget.capture(st, row); err != nil {
			return session.Decision{}, err
		}
		if !inserted {
			return session.Decision{}, nil
		}
		factID, err := executionID("fact", st.SessionID, ev.EffectID, ev.ReceiverReceiptID)
		if err != nil {
			return session.Decision{}, err
		}
		outcome, cancel := effectKnowledge(row.OutcomeKnowledge), effectCancellation(row.CancelDisposition)
		if outcome == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED || cancel == v2.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
			return session.Decision{}, effect.ErrInvalid
		}
		env := executionEnvelope(st, exec)
		if len(ev.Labels) > 0 || ev.Untrusted {
			var labels []string
			if len(ev.Labels) > 0 {
				var err error
				labels, err = policy.NormalizeLabels(ev.Labels)
				if err != nil {
					return session.Decision{}, err
				}
			}
			tc := policy.TaintContext{Labels: labels}
			if ev.Untrusted {
				tc.Provenance = v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
			}
			tainted := session.TaintEnvelope(st, tc)
			if env == nil {
				env = tainted
			} else {
				env = proto.CloneOf(env)
				env.DataLabels = tainted.GetDataLabels()
				env.Provenance = tainted.GetProvenance()
			}
		}
		if row.DispatchEpoch < 0 {
			return session.Decision{}, effect.ErrInvalid
		}
		event := &v2.Event{
			Envelope: env,
			Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
				EffectId: ev.EffectID, FactId: factID, ReceiverReceiptId: ev.ReceiverReceiptID,
				DispatchEpoch: uint64(row.DispatchEpoch), OutcomeKnowledge: outcome, CancelDisposition: cancel,
				EvidenceRef: ev.EvidenceRef, EvidenceSha256: ev.EvidenceSHA256, EvidenceMediaType: ev.EvidenceMediaType,
			}},
		}
		events := make([]*v2.Event, 0, len(preEvents)+1)
		events = append(events, preEvents...)
		events = append(events, event)
		wake := !ev.AfterClose && (prior.OutcomeKnowledge != outcome || prior.CancelDisposition != cancel)
		return session.Decision{Events: events, Wake: wake}, nil
	})

	return updatedSt, committed, s.settleEvidence(ctx, &budget, &ev, err)
}

func effectKnowledge(outcome effect.OutcomeKnowledge) v2.OutcomeKnowledge {
	switch outcome {
	case effect.Pending:
		return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING
	case effect.Succeeded:
		return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
	case effect.FailedConfirmed:
		return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED
	case effect.Unknown:
		return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN
	case effect.ConflictedReview:
		return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW
	default:
		return v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED
	}
}

func effectCancellation(cancel effect.CancelDisposition) v2.CancelDisposition {
	switch cancel {
	case effect.CancelNone:
		return v2.CancelDisposition_CANCEL_DISPOSITION_NONE
	case effect.CancelRequested:
		return v2.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED
	case effect.CancelledBeforeDispatch:
		return v2.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH
	case effect.CancellationAcknowledged:
		return v2.CancelDisposition_CANCEL_DISPOSITION_CANCELLATION_ACKNOWLEDGED
	default:
		return v2.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED
	}
}

// FinishUnknownEffect 将对账超时向 Unknown 的状态转移与事件发布/唤醒放进同一个 Session 事务中原子提交；
// 任意一步失败则整事务回滚并保留对账调度以便下轮重试。
func (s *Service) FinishUnknownEffect(ctx context.Context, row effect.Effect, claim int64) (effect.Effect, error) {
	if s == nil || s.Store == nil || s.Effects == nil || s.ExecutionTransaction == nil {
		return effect.Effect{}, ErrExecutionConfiguration
	}
	if err := s.checkExecutionDeletion(ctx, row.SessionID); err != nil {
		return effect.Effect{}, err
	}
	var updated effect.Effect
	err := s.updateExecution(ctx, row.SessionID, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		var err error
		updated, err = stores.Effects.FinishReconcile(ctx, row.Key, claim, time.Time{})
		if err != nil {
			return session.Decision{}, err
		}
		if st.Closed != nil || updated.OutcomeKnowledge != effect.Unknown {
			return session.Decision{}, nil
		}
		track := st.EffectStates.Get(row.EffectID)
		if !track.Dispatched || track.OutcomeKnowledge != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
			return session.Decision{}, nil
		}
		factID, err := executionID("fact", st.SessionID, row.EffectID, "unknown")
		if err != nil {
			return session.Decision{}, err
		}
		cancel := effectCancellation(updated.CancelDisposition)
		if cancel == v2.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
			cancel = v2.CancelDisposition_CANCEL_DISPOSITION_NONE
		}
		if updated.DispatchEpoch < 0 {
			return session.Decision{}, effect.ErrInvalid
		}
		return session.Decision{
			Events: []*v2.Event{{
				Envelope: executionEnvelope(st, st.Executions.Get(updated.ExecID)),
				Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
					EffectId:          row.EffectID,
					FactId:            factID,
					ReceiverReceiptId: "reconcile:unknown",
					DispatchEpoch:     uint64(updated.DispatchEpoch),
					OutcomeKnowledge:  v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
					CancelDisposition: cancel,
				}},
			}},
			Wake: true,
		}, nil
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
	if updated.OutcomeKnowledge == effect.Unknown {
		if bErr := s.HoldUnknownEffectBudget(context.WithoutCancel(ctx), row.Key); bErr != nil {
			return updated, bErr
		}
	}
	return updated, nil
}
