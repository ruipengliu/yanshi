package service

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// EffectDispatchAdapter 是 L0 注册的派发端。接收方在执行前仍须核对命令、凭证和截止时间。
type EffectDispatchAdapter struct {
	ID                 string
	InitialReconcileAt time.Time
	Command            effect.ApprovalInput
	Dispatch           func(context.Context, *session.State, effect.Effect, effect.ApprovalInput, effect.ApprovalProof) (*effect.Evidence, error)
}

// 预检和派发事务分别核对当前代次，覆盖预检后撤回和待审批时直接携凭证派发的情形。
func bindDispatchEpoch(row effect.Effect, command *effect.ApprovalInput) error {
	if (row.ApprovalProofID != "" && row.ApprovalRevocationEpoch != row.AuthorizationEpoch) ||
		(command.RevocationEpoch != 0 && command.RevocationEpoch != row.AuthorizationEpoch) {
		return auth.ErrInvalidKernelToken
	}
	command.RevocationEpoch = row.AuthorizationEpoch
	return nil
}

// DispatchEffect 原子提交第一笔派发记录后才把命令交给适配器。
func (s *Service) DispatchEffect(ctx context.Context, sid, effectID string, adapter EffectDispatchAdapter, proof effect.ApprovalProof) (err error) {
	_, _, err = s.dispatchEffect(ctx, sid, effectID, nil, effect.Effect{}, adapter, proof)
	return err
}

// DispatchEffectWithState 复用调用方已加载的会话投影与效果账本行，沿用增量同步路径并显式返回最新投影；
// 若本次连续提交未穿插其他并发事件，同时返回已提交事件供 Worker 免去二次读日志。
func (s *Service) DispatchEffectWithState(ctx context.Context, knownSt *session.State, knownRow effect.Effect, adapter EffectDispatchAdapter, proof effect.ApprovalProof) (*session.State, []*v1.Event, error) {
	if knownSt == nil {
		return s.dispatchEffect(ctx, knownRow.SessionID, knownRow.EffectID, nil, effect.Effect{}, adapter, proof)
	}
	return s.dispatchEffect(ctx, knownSt.SessionID, knownRow.EffectID, knownSt, knownRow, adapter, proof)
}

func (s *Service) dispatchEffect(ctx context.Context, sid, effectID string, knownSt *session.State, knownRow effect.Effect, adapter EffectDispatchAdapter, proof effect.ApprovalProof) (_ *session.State, _ []*v1.Event, err error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return knownSt, nil, err
	}
	if adapter.ID == "" || adapter.Dispatch == nil || effectID == "" {
		return knownSt, nil, ErrInvalid
	}
	span := s.Tracer.Start(tracing.EffectDispatch, tracing.Session(sid), tracing.EffectID(effectID))
	defer func() { span.End(tracing.OutcomeFromError(err)) }()
	key := effect.Key{SessionID: sid, EffectID: effectID}
	var st *session.State
	var row effect.Effect
	var startSeq uint64
	usedKnown := knownSt != nil && knownSt.SessionID == sid && knownSt.Created != nil && knownSt.Seq > 0 && knownRow.Key == key
	if usedKnown {
		if s.Store == nil || s.Effects == nil {
			return knownSt, nil, ErrExecutionConfiguration
		}
		if err := txscope.RequireOutside(ctx); err != nil {
			return knownSt, nil, errors.Join(policy.ErrDenied, err)
		}
		if !hasSessionAccess(ctx, knownSt) {
			return knownSt, nil, ErrNotFound
		}
		st, row = knownSt, knownRow
		startSeq = knownSt.Seq
	} else {
		st, row, err = s.loadForEffectCheck(ctx, key, true)
		if err != nil {
			return knownSt, nil, err
		}
	}
	command := adapter.Command
	command.ParamsJSON = slices.Clone(command.ParamsJSON)
	command.RequiredParams = slices.Clone(command.RequiredParams)
	command.Projection = proto.CloneOf(command.Projection)
	command.Prepared = proto.CloneOf(command.Prepared)
	checkedAt, err := s.checkEffectDisclosureWith(ctx, st, row, adapter.ID, command, &proof)
	if errors.Is(err, eventlog.ErrConflict) && usedKnown {
		// 调用方缓存投影已落后于日志头时回退到权威读取重验一次。
		st, row, err = s.loadForEffectCheck(ctx, key, true)
		if err != nil {
			return knownSt, nil, err
		}
		checkedAt, err = s.checkEffectDisclosureWith(ctx, st, row, adapter.ID, command, &proof)
	}
	if err != nil {
		return knownSt, nil, err
	}
	var sent effect.Effect
	updatedSt, dispatchEvents, err := s.updateExecutionWithState(ctx, sid, st, func(ctx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
		track, ok := st.EffectStates.Lookup(effectID)
		if st.Closed != nil || track.Dispatched || st.Seq != checkedAt {
			return txPlan{}, ErrConflict
		}
		if !ok {
			return txPlan{}, ErrNotFound
		}
		row, err := view.GetEffect(ctx, effectID)
		if err != nil {
			return txPlan{}, err
		}
		if row.Key != key || row.AdapterID != adapter.ID {
			return txPlan{}, ErrInvalid
		}
		exec := st.Executions.Get(row.ExecID)
		if row.ExecID != "" && !executionSourceRunOpen(st, exec) {
			return txPlan{}, ErrConflict
		}
		setExecutionTrace(span, exec)
		if err := bindDispatchEpoch(row, &command); err != nil {
			return txPlan{}, err
		}
		command.ApprovalTarget = approvalTarget(st, row, command.Approver, command.RevocationEpoch)
		verified, needApprove, err := s.authorizeEffectDispatchPlan(ctx, view, row, command, proof)
		if err != nil {
			return txPlan{}, err
		}
		reconcileAt := s.Store.Clock.Now().Add(s.effectCallTimeout())
		if !adapter.InitialReconcileAt.IsZero() {
			reconcileAt = adapter.InitialReconcileAt
		}
		now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
		mutate := func(e *storage.Effect, at time.Time) error {
			before := *e
			if needApprove != nil {
				if err := effect.ApplyApprove(e, *needApprove, at); err != nil {
					return err
				}
			}
			if err := effect.ApplyDispatchStarted(e, effect.Dispatch{Proof: verified, ReconcileAt: reconcileAt}, at); err != nil {
				return err
			}
			if *e != before {
				e.UpdatedAt = at
			}
			return nil
		}
		preview := row
		if err := mutate(&preview, now); err != nil {
			return txPlan{}, err
		}
		sent = preview
		dec, err := core.PlanEffectDispatch(st, st.Executions.Get(preview.ExecID), effectRecord(preview))
		if err != nil {
			if errors.Is(err, core.ErrInvalid) {
				return txPlan{}, effect.ErrInvalid
			}
			return txPlan{}, err
		}
		mut := storage.EffectMutation{
			EffectID: effectID,
			Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
				if err := mutate(e, s.Store.Clock.Now().UTC().Truncate(time.Microsecond)); err != nil {
					return err
				}
				sent = *e
				return nil
			},
		}
		return txPlan{Decision: session.DecisionFromCore(dec), Effects: []storage.EffectMutation{mut}}, nil
	})
	if err != nil {
		return knownSt, nil, err
	}
	recheckedSt, err := s.recheckDeliveryWithState(ctx, updatedSt, true, sent, command, &proof)
	if err != nil {
		return updatedSt, nil, err
	}
	if recheckedSt != nil {
		updatedSt = recheckedSt
	}
	remaining := sent.NextReconcileAt.Sub(s.Store.Clock.Now())
	if remaining <= 0 {
		return updatedSt, nil, effect.ErrTransition
	}
	callCtx, cancel := context.WithTimeout(span.Context(ctx), min(remaining, s.effectCallTimeout()))
	proof.ID = sent.ApprovalProofID
	ev, callErr := adapter.Dispatch(callCtx, updatedSt, sent, command, proof)
	cancel()
	if ev == nil {
		if callErr == nil && updatedSt != nil {
			if usedKnown && updatedSt.Seq == startSeq+uint64(len(dispatchEvents)) {
				return updatedSt, dispatchEvents, nil
			}
			return updatedSt, nil, nil
		}
		return updatedSt, nil, callErr
	}
	if ev.Key != key {
		return updatedSt, nil, errors.Join(callErr, effect.ErrInvalid)
	}
	finalSt, evidenceEvents, recErr := s.recordEffectEvidenceWithState(context.WithoutCancel(ctx), updatedSt, *ev, nil)
	if callErr == nil && recErr == nil && finalSt != nil {
		combined := make([]*v1.Event, 0, len(dispatchEvents)+len(evidenceEvents))
		combined = append(combined, dispatchEvents...)
		combined = append(combined, evidenceEvents...)
		if usedKnown && finalSt.Seq == startSeq+uint64(len(combined)) {
			return finalSt, combined, nil
		}
		return finalSt, nil, nil
	}
	if finalSt != nil {
		return finalSt, nil, errors.Join(callErr, recErr)
	}
	return updatedSt, nil, errors.Join(callErr, recErr)
}

// StartEffectRetry 与首投使用同一个提交边界。投递号记录已获准的尝试，不证明远端收到了请求。
func (s *Service) StartEffectRetry(ctx context.Context, key effect.Key, d effect.Dispatch) (effect.Effect, error) {
	if d.Claim <= 0 {
		return effect.Effect{}, effect.ErrClaimLost
	}
	var sent effect.Effect
	err := s.updateExecution(ctx, key.SessionID, func(ctx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
		if !st.EffectStates.Get(key.EffectID).Dispatched {
			return txPlan{}, ErrConflict
		}
		cur, err := view.GetEffect(ctx, key.EffectID)
		if err != nil {
			return txPlan{}, err
		}
		mutate := func(e *storage.Effect, at time.Time) error {
			before := *e
			if err := effect.ApplyDispatchStarted(e, d, at); err != nil {
				return err
			}
			if *e != before {
				e.UpdatedAt = at
			}
			return nil
		}
		preview := cur
		if err := mutate(&preview, s.Store.Clock.Now().UTC().Truncate(time.Microsecond)); err != nil {
			return txPlan{}, err
		}
		exec := st.Executions.Get(preview.ExecID)
		if !executionSourceRunOpen(st, exec) || preview.DeliveryNo < 2 || preview.DispatchEpoch <= 0 {
			return txPlan{}, ErrConflict
		}
		sent = preview
		dec, err := core.PlanEffectDispatch(st, exec, effectRecord(preview))
		if err != nil {
			if errors.Is(err, core.ErrInvalid) {
				return txPlan{}, effect.ErrInvalid
			}
			return txPlan{}, err
		}
		mut := storage.EffectMutation{
			EffectID: key.EffectID,
			Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
				if err := mutate(e, s.Store.Clock.Now().UTC().Truncate(time.Microsecond)); err != nil {
					return err
				}
				sent = *e
				return nil
			},
		}
		return txPlan{Decision: session.DecisionFromCore(dec), Effects: []storage.EffectMutation{mut}}, nil
	})
	if err != nil {
		return effect.Effect{}, err
	}
	return sent, nil
}

const effectCallTimeout = 5 * time.Second

func (s *Service) effectCallTimeout() time.Duration {
	if s != nil && s.EffectCallTimeout > 0 {
		return s.EffectCallTimeout
	}
	return effectCallTimeout
}

func (s *Service) authorizeEffectDispatchPlan(ctx context.Context, view storage.SessionView, row effect.Effect,
	command effect.ApprovalInput, proof effect.ApprovalProof) (effect.VerifiedApproval, *effect.VerifiedApproval, error) {
	approval := s.approvalInTx(view)
	var verified effect.VerifiedApproval
	if row.DispatchStage == effect.Ready && row.ApprovalProofID == "" {
		binding, err := approval.Bind(ctx, command)
		if err == nil && (binding.ParamsSHA256 != row.ParamsSHA256 || binding.ProjectionSHA256 != row.ProjectionSHA256) {
			err = effect.ErrInvalid
		}
		return verified, nil, err
	}
	if s.KernelKeys == nil {
		return verified, nil, ErrExecutionConfiguration
	}
	var needApprove *effect.VerifiedApproval
	if row.DispatchStage == effect.AwaitingApproval || row.DispatchStage == effect.Planned {
		approved, err := approval.VerifyApproval(ctx, s.KernelKeys, proof.Token, command)
		if err != nil {
			return verified, nil, err
		}
		needApprove = &approved
	}
	verified, err := approval.VerifyDispatch(ctx, s.KernelKeys, proof.Token, command)
	return verified, needApprove, err
}
