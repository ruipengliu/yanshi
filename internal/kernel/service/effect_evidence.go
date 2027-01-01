package service

import (
	"context"
	"errors"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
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
		dec, err := core.PlanEffectEvidence(st, exec, prior, effectRecord(row), core.EvidenceSpec{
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
			if errors.Is(err, core.ErrInvalid) {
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
		return txPlan{Decision: session.DecisionFromCore(dec), Effects: []storage.EffectMutation{mut}}, nil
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
		dec, err := core.PlanUnknownEffect(st, effectRecord(preview), factID)
		if errors.Is(err, core.ErrInvalid) {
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
		return txPlan{Decision: session.DecisionFromCore(dec), Effects: []storage.EffectMutation{mut}}, nil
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

// NodeResult 写入设备返回的效果结果（网关）。
func (s *Service) NodeResult(ctx context.Context, sessionID, execID, callID string, content []*v1.ContentBlock, isErr bool) error {
	return s.NodeReceipt(ctx, sessionID, execID, &v1.InvokeResult{CallId: callID, Content: content, IsError: isErr})
}

// NodeReceipt 校验设备回传的效果归属，保留可选结果字段的存在性，在线与补传走同一证据路径。
func (s *Service) NodeReceipt(ctx context.Context, sessionID, _ string, res *v1.InvokeResult) error {
	sid, effID, ok := ParseNodeEffectCallID(res.GetCallId())
	if !ok || sid != sessionID || s.Effects == nil {
		return session.ErrInvalid
	}
	if err := s.checkExecutionDeletion(ctx, sessionID); err != nil {
		if errors.Is(err, ErrNotFound) {
			return session.ErrGone
		}
		return err
	}
	row, err := s.Effects.Get(ctx, effect.Key{SessionID: sessionID, EffectID: effID})
	if err != nil {
		if errors.Is(err, effect.ErrNotFound) {
			return session.ErrInvalid
		}
		return err
	}
	return s.recordNodeEffectResult(ctx, row, row.Recipient, res)
}

// DelegationResult 将子 Session 执行终态作为 ChildExecutionAdapterID 效果证据写入父 Session。
// copies 是交还给父 Session 的工件副本，与结果在同一事务决策中写入；labels 由受信委托路径传递给父 Session。
func (s *Service) DelegationResult(ctx context.Context, sessionID, _, effectID string, content []*v1.ContentBlock, isErr bool, copies []*v1.ArtifactCopied, labels ...string) error {
	st, err := s.Store.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	if st.Created == nil {
		return session.ErrGone
	}
	if s.Effects == nil || !st.EffectStates.Get(effectID).Dispatched {
		return session.ErrInvalid
	}
	row, err := s.Effects.Get(ctx, effect.Key{SessionID: sessionID, EffectID: effectID})
	if err != nil {
		if errors.Is(err, effect.ErrNotFound) {
			return session.ErrInvalid
		}
		return err
	}
	if row.AdapterID != effect.ChildExecutionAdapterID {
		return session.ErrInvalid
	}
	outcome := effect.Succeeded
	if isErr {
		outcome = effect.FailedConfirmed
	}
	// 子 Worker 接管可能重复报告同一终态，避免为同一回执再生成不同的工件引用。
	if row.OutcomeKnowledge == outcome {
		return nil
	}
	ref, sha, mediaType, artErr := s.StoreEffectResultArtifact(ctx, sessionID, row.EffectID, row.DeliveryNo, &v1.EffectResultBody{
		Content: content,
		IsError: isErr,
	})
	if artErr != nil {
		return artErr
	}
	var preEvents []*v1.Event
	for _, c := range copies {
		preEvents = append(preEvents, &v1.Event{Payload: &v1.Event_ArtifactCopied{ArtifactCopied: c}})
	}
	return s.recordEffectEvidenceWithEvents(ctx, effect.Evidence{
		Key:               row.Key,
		AdapterID:         row.AdapterID,
		Recipient:         row.Recipient,
		ParamsSHA256:      row.ParamsSHA256,
		DispatchEpoch:     row.DispatchEpoch,
		ReceiverReceiptID: "child:" + effectID,
		Outcome:           outcome,
		EvidenceRef:       ref,
		EvidenceSHA256:    sha,
		EvidenceMediaType: mediaType,
		Labels:            labels,
	}, preEvents)
}

// touch 在开启新执行之后按 TouchEvery 分段更新索引中的最近输入时间；prev 是此前最近一次执行的请求时间。
func (s *Service) touch(ctx context.Context, endUser, sessionID string, prev time.Time) error {
	now := s.Store.Clock.Now()
	if s.Index == nil || (!prev.IsZero() && now.Truncate(lifecycle.TouchEvery).Equal(prev.Truncate(lifecycle.TouchEvery))) {
		return nil
	}
	return s.Index.Touch(ctx, endUser, sessionID, now)
}

// IsDropped 报告 NodeResult 的错误是否表示结果作废（效果已不在等待、Session 已删除），而不是存储故障。
func IsDropped(err error) bool {
	return errors.Is(err, session.ErrInvalid) || errors.Is(err, session.ErrGone)
}
