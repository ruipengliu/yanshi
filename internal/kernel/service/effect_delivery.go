package service

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// EffectDispatchAdapter 是 L0 注册的派发端。接收方在执行前仍须核对命令、凭证和截止时间。
type EffectDispatchAdapter struct {
	ID                 string
	InitialReconcileAt time.Time
	Command            effect.ApprovalInput
	Dispatch           func(context.Context, effect.Effect, effect.ApprovalInput, effect.ApprovalProof) (*effect.Evidence, error)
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
	_, err = s.dispatchEffect(ctx, sid, effectID, nil, effect.Effect{}, adapter, proof)
	return err
}

// DispatchEffectWithState 复用调用方已加载的会话投影与效果账本行，沿用增量同步路径并在完成后回写最新投影；
// 若本次连续提交未穿插其他并发事件，同时返回已提交事件供 Worker 免去二次读日志。
func (s *Service) DispatchEffectWithState(ctx context.Context, knownSt *session.State, knownRow effect.Effect, adapter EffectDispatchAdapter, proof effect.ApprovalProof) ([]*v1.Event, error) {
	if knownSt == nil {
		return s.dispatchEffect(ctx, knownRow.SessionID, knownRow.EffectID, nil, effect.Effect{}, adapter, proof)
	}
	return s.dispatchEffect(ctx, knownSt.SessionID, knownRow.EffectID, knownSt, knownRow, adapter, proof)
}

func (s *Service) dispatchEffect(ctx context.Context, sid, effectID string, knownSt *session.State, knownRow effect.Effect, adapter EffectDispatchAdapter, proof effect.ApprovalProof) (_ []*v1.Event, err error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return nil, err
	}
	if adapter.ID == "" || adapter.Dispatch == nil || effectID == "" {
		return nil, ErrInvalid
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
			return nil, ErrExecutionConfiguration
		}
		if err := txscope.RequireOutside(ctx); err != nil {
			return nil, errors.Join(policy.ErrDenied, err)
		}
		if !hasSessionAccess(ctx, knownSt) {
			return nil, ErrNotFound
		}
		st, row = knownSt, knownRow
		startSeq = knownSt.Seq
	} else {
		st, row, err = s.loadForEffectCheck(ctx, key, true)
		if err != nil {
			return nil, err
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
			return nil, err
		}
		checkedAt, err = s.checkEffectDisclosureWith(ctx, st, row, adapter.ID, command, &proof)
	}
	if err != nil {
		return nil, err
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
		verified, needApprove, err := s.authorizeEffectDispatchPlan(ctx, row, command, proof)
		if err != nil {
			return txPlan{}, err
		}
		reconcileAt := s.Store.Clock.Now().Add(s.effectCallTimeout())
		if !adapter.InitialReconcileAt.IsZero() {
			reconcileAt = adapter.InitialReconcileAt
		}
		now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
		preview := row
		if needApprove != nil {
			if err := effect.ApplyApprove(&preview, *needApprove, now); err != nil {
				return txPlan{}, err
			}
		}
		if err := effect.ApplyDispatchStarted(&preview, effect.Dispatch{Proof: verified, ReconcileAt: reconcileAt}, now); err != nil {
			return txPlan{}, err
		}
		if preview != row {
			preview.UpdatedAt = now
		}
		sent = preview
		dec, err := transition.PlanEffectDispatch(st, st.Executions.Get(preview.ExecID), preview)
		if err != nil {
			if errors.Is(err, transition.ErrInvalid) {
				return txPlan{}, effect.ErrInvalid
			}
			return txPlan{}, err
		}
		mut := storage.EffectMutation{
			EffectID: effectID,
			Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
				at := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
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
				sent = *e
				return nil
			},
		}
		return txPlan{Decision: dec, Effects: []storage.EffectMutation{mut}}, nil
	})
	if err != nil {
		return nil, err
	}
	recheckedSt, err := s.recheckDeliveryWithState(ctx, updatedSt, true, sent, command, &proof)
	if err != nil {
		return nil, err
	}
	if recheckedSt != nil {
		updatedSt = recheckedSt
	}
	remaining := sent.NextReconcileAt.Sub(s.Store.Clock.Now())
	if remaining <= 0 {
		return nil, effect.ErrTransition
	}
	callCtx, cancel := context.WithTimeout(span.Context(ctx), min(remaining, s.effectCallTimeout()))
	proof.ID = sent.ApprovalProofID
	ev, callErr := adapter.Dispatch(callCtx, sent, command, proof)
	cancel()
	if ev == nil {
		if callErr == nil && knownSt != nil && updatedSt != nil {
			*knownSt = *updatedSt
			if usedKnown && updatedSt.Seq == startSeq+uint64(len(dispatchEvents)) {
				return dispatchEvents, nil
			}
		}
		return nil, callErr
	}
	if ev.Key != key {
		return nil, errors.Join(callErr, effect.ErrInvalid)
	}
	finalSt, evidenceEvents, recErr := s.recordEffectEvidenceWithState(context.WithoutCancel(ctx), updatedSt, *ev, nil)
	if callErr == nil && recErr == nil && knownSt != nil && finalSt != nil {
		*knownSt = *finalSt
		combined := make([]*v1.Event, 0, len(dispatchEvents)+len(evidenceEvents))
		combined = append(combined, dispatchEvents...)
		combined = append(combined, evidenceEvents...)
		if usedKnown && finalSt.Seq == startSeq+uint64(len(combined)) {
			return combined, nil
		}
	}
	return nil, errors.Join(callErr, recErr)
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
		now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
		preview := cur
		if err := effect.ApplyDispatchStarted(&preview, d, now); err != nil {
			return txPlan{}, err
		}
		if preview != cur {
			preview.UpdatedAt = now
		}
		exec := st.Executions.Get(preview.ExecID)
		if !executionSourceRunOpen(st, exec) || preview.DeliveryNo < 2 || preview.DispatchEpoch <= 0 {
			return txPlan{}, ErrConflict
		}
		sent = preview
		dec, err := transition.PlanEffectDispatch(st, exec, preview)
		if err != nil {
			if errors.Is(err, transition.ErrInvalid) {
				return txPlan{}, effect.ErrInvalid
			}
			return txPlan{}, err
		}
		mut := storage.EffectMutation{
			EffectID: key.EffectID,
			Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
				at := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
				before := *e
				if err := effect.ApplyDispatchStarted(e, d, at); err != nil {
					return err
				}
				if *e != before {
					e.UpdatedAt = at
				}
				sent = *e
				return nil
			},
		}
		return txPlan{Decision: dec, Effects: []storage.EffectMutation{mut}}, nil
	})
	if err != nil {
		return effect.Effect{}, err
	}
	return sent, nil
}

// CancelEffect 先提交取消事实，只有确认未派发才能释放占用。重复请求继续补做对账。
func (s *Service) CancelEffect(ctx context.Context, sid, effectID string) error {
	if _, err := s.Load(ctx, sid); err != nil {
		return err
	}
	return s.cancelEffectWithProof(ctx, sid, effectID, "", "")
}

func (s *Service) cancelExecutionEffects(ctx context.Context, st *session.State, execID, reason string) error {
	if st == nil || st.Closed != nil || !s.canWriteEffects() {
		return nil
	}
	exec := st.Executions.Get(execID)
	if exec == nil {
		return nil
	}
	var errs []error
	for _, effectID := range exec.PendingEffectIDs(st) {
		if err := s.cancelEffectWithProof(ctx, st.SessionID, effectID, reason, ""); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// CancelExpiredApproval 仅消费账本上已过期、尚未派发的批准。并发派发获胜时继续走对账。
func (s *Service) CancelExpiredApproval(ctx context.Context, key effect.Key) error {
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	if row.ApprovalProofID == "" || row.DispatchStage != effect.Ready {
		return ErrConflict
	}
	if row.CancelDisposition == effect.CancelNone {
		st, err := s.Load(ctx, key.SessionID)
		if err != nil {
			return err
		}
		if err := effect.CheckApprovalLifetime(row, st.Created.GetBusinessLine(), s.KernelKeys, s.Store.Clock.Now()); !errors.Is(err, auth.ErrApprovalExpired) {
			if err != nil {
				return err
			}
			return ErrConflict
		}
	}
	return s.cancelEffectWithProof(ctx, key.SessionID, key.EffectID, "approval_expired", row.ApprovalProofID)
}

func (s *Service) cancelEffectWithProof(ctx context.Context, sid, effectID, reason, proofID string) error {
	var cancelNode struct {
		endUser, nodeID string
		needed          bool
	}
	var cancelChild struct {
		endUser string
		needed  bool
	}
	err := s.updateExecution(ctx, sid, func(ctx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
		cancelNode = struct {
			endUser, nodeID string
			needed          bool
		}{}
		cancelChild = struct {
			endUser string
			needed  bool
		}{}
		track, exists := st.EffectStates.Lookup(effectID)
		if !exists {
			return txPlan{}, ErrNotFound
		}
		isReplay := track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE
		row, err := view.GetEffect(ctx, effectID)
		if err != nil {
			return txPlan{}, err
		}
		var muts []storage.EffectMutation
		if !isReplay {
			if st.Closed != nil {
				return txPlan{}, ErrConflict
			}
			if proofID != "" {
				if row.DispatchStage != effect.Ready || row.ApprovalProofID != proofID || row.DeliveryNo != 0 || track.Dispatched {
					return txPlan{}, ErrConflict
				}
			}
			now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
			before := row
			effect.ApplyRequestCancel(&row, now)
			if row != before {
				row.UpdatedAt = now
			}
			muts = []storage.EffectMutation{{
				EffectID: effectID,
				Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
					at := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
					prev := *e
					effect.ApplyRequestCancel(e, at)
					if *e != prev {
						e.UpdatedAt = at
					}
					return nil
				},
			}}
		}
		if row.AdapterID == effect.NodeAdapterID &&
			(row.DispatchStage == effect.DispatchStarted || track.Dispatched) {
			cancelNode.endUser = st.Created.GetEndUser()
			cancelNode.nodeID = row.Recipient
			cancelNode.needed = true
		}
		if row.AdapterID == effect.ChildExecutionAdapterID &&
			(row.DispatchStage == effect.DispatchStarted || track.Dispatched) {
			cancelChild.endUser = st.Created.GetEndUser()
			cancelChild.needed = true
		}
		if isReplay {
			return txPlan{}, nil
		}
		exec := st.Executions.Get(row.ExecID)
		dec := transition.PlanEffectCancel(st, exec, row, reason, row.AdapterID == effect.OutputAdapterID)
		return txPlan{Decision: dec, Effects: muts}, nil
	})
	if err == nil && cancelNode.needed && s.Nodes != nil {
		if cancelErr := s.Nodes.Cancel(ctx, cancelNode.endUser, cancelNode.nodeID, NodeEffectCallID(sid, effectID)); cancelErr != nil {
			return cancelErr
		}
	}
	if err == nil && cancelChild.needed && s.CancelChild != nil {
		if cancelErr := s.CancelChild(ctx, sid, effectID, cancelChild.endUser); cancelErr != nil {
			return cancelErr
		}
	}
	return err
}

const effectCallTimeout = 5 * time.Second

func (s *Service) effectCallTimeout() time.Duration {
	if s != nil && s.EffectCallTimeout > 0 {
		return s.EffectCallTimeout
	}
	return effectCallTimeout
}

func (s *Service) authorizeEffectDispatchPlan(ctx context.Context, row effect.Effect,
	command effect.ApprovalInput, proof effect.ApprovalProof) (effect.VerifiedApproval, *effect.VerifiedApproval, error) {
	var verified effect.VerifiedApproval
	if row.DispatchStage == effect.Ready && row.ApprovalProofID == "" {
		binding, err := s.EffectApproval.Bind(ctx, command)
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
		approved, err := s.EffectApproval.VerifyApproval(ctx, s.KernelKeys, proof.Token, command)
		if err != nil {
			return verified, nil, err
		}
		needApprove = &approved
	}
	verified, err := s.EffectApproval.VerifyDispatch(ctx, s.KernelKeys, proof.Token, command)
	return verified, needApprove, err
}

// RecheckEffectRetry 绑定这次领取或重投的账本记录，不能用同一键的最新记录替旧投递做授权。
func (s *Service) RecheckEffectRetry(ctx context.Context, row effect.Effect) error {
	_, err := s.recheckDeliveryWithState(ctx, nil, false, row, effect.ApprovalInput{}, nil)
	return err
}

// 派发标记已经提交，其他效果仍可在交付前追加结果。只有日志向前推进才重读，
// 每轮重新核对整套权限。账本代次变化、钩子拒绝或实际调用出错都不在这里重试。
func (s *Service) recheckDeliveryWithState(ctx context.Context, known *session.State, freshCommit bool, sent effect.Effect, command effect.ApprovalInput, proof *effect.ApprovalProof) (*session.State, error) {
	if s.Store == nil || s.Store.Clock == nil || s.Effects == nil {
		return nil, ErrExecutionConfiguration
	}
	if err := txscope.RequireOutside(ctx); err != nil {
		return nil, err
	}
	// 限制一个交付连续占用工作协程的轮次。持续写入时保留已提交的派发记录，交给对账器。
	const maxChecks = 8
	st := known
	for range maxChecks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if freshCommit && st != nil {
			// 刚由本调用方在同一请求内提交 EffectDispatched：跳过钩子前重复全量加载，
			// 钩子执行后仍强制执行 requireDelivery + checkLiveHead + CheckDispatchApproval 屏障。
			freshCommit = false
			if !st.EffectStates.Get(sent.EffectID).Dispatched || !executionSourceRunOpen(st, st.Executions.Get(sent.ExecID)) {
				return nil, ErrConflict
			}
		} else {
			var err error
			if st != nil {
				st, err = s.syncVisible(ctx, st)
			} else {
				st, err = s.loadVisible(ctx, sent.SessionID)
			}
			if err != nil {
				return nil, err
			}
			if !st.EffectStates.Get(sent.EffectID).Dispatched || !executionSourceRunOpen(st, st.Executions.Get(sent.ExecID)) {
				return nil, ErrConflict
			}
			if err := s.requireDelivery(ctx, sent); err != nil {
				return nil, err
			}
		}
		if !knownFreshHead(st, known) {
			if err := s.checkLiveHead(ctx, st); errors.Is(err, eventlog.ErrConflict) {
				known = nil
				continue
			} else if err != nil {
				return nil, err
			}
		}
		known = nil
		if _, err := s.evaluateEffectDisclosure(ctx, st, sent, sent.AdapterID, command, proof); err != nil {
			return nil, err
		}
		// 钩子可能跨过取消、撤权或另一轮投递。账本更新不一定会推进会话日志。
		if err := s.requireDelivery(ctx, sent); err != nil {
			return nil, err
		}
		if err := s.checkLiveHead(ctx, st); errors.Is(err, eventlog.ErrConflict) {
			continue
		} else if err != nil {
			return nil, err
		}
		if sent.ApprovalProofID != "" {
			if err := effect.CheckDispatchApproval(sent, st.Created.GetBusinessLine(), s.KernelKeys); err != nil {
				return nil, err
			}
		}
		return st, ctx.Err()
	}
	return nil, ErrConflict
}

func knownFreshHead(st, initial *session.State) bool {
	return st != nil && initial != nil && st == initial
}

func (s *Service) requireDelivery(ctx context.Context, sent effect.Effect) error {
	row, err := s.Effects.Get(ctx, sent.Key)
	if err != nil {
		return err
	}
	if row != sent || !dispatchable(row, s.Store.Clock.Now()) {
		return ErrConflict
	}
	return nil
}

// AuthorizeEffectRetry 在对账器重投前复查已固化的披露约束；对账器独立校验绑定的批准凭证。
func (s *Service) AuthorizeEffectRetry(ctx context.Context, key effect.Key) error {
	_, _, err := s.checkRetryDisclosure(ctx, key)
	return err
}

// CheckEffectBeforePoll 复核披露策略并报告首投审批状态。复用同一份会话和账本快照，不签发执行许可。
func (s *Service) CheckEffectBeforePoll(ctx context.Context, key effect.Key) error {
	st, row, err := s.checkRetryDisclosure(ctx, key)
	if err != nil || row.ApprovalProofID == "" {
		return err
	}
	return effect.CheckDispatchApproval(row, st.Created.GetBusinessLine(), s.KernelKeys)
}

func (s *Service) checkRetryDisclosure(ctx context.Context, key effect.Key) (*session.State, effect.Effect, error) {
	st, row, err := s.loadForEffectCheck(ctx, key, true)
	if err != nil {
		return nil, effect.Effect{}, err
	}
	_, err = s.checkEffectDisclosureWith(ctx, st, row, row.AdapterID, effect.ApprovalInput{}, nil)
	return st, row, err
}
