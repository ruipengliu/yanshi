package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi/storage"
)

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
			applyCancel := func(e *storage.Effect, at time.Time) {
				before := *e
				effect.ApplyRequestCancel(e, at)
				if *e != before {
					e.UpdatedAt = at
				}
			}
			applyCancel(&row, s.Store.Clock.Now().UTC().Truncate(time.Microsecond))
			muts = []storage.EffectMutation{{
				EffectID: effectID,
				Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
					applyCancel(e, s.Store.Clock.Now().UTC().Truncate(time.Microsecond))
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
		dec := core.PlanEffectCancel(st, exec, effectRecord(row), reason, row.AdapterID == effect.OutputAdapterID)
		return txPlan{Decision: session.DecisionFromCore(dec), Effects: muts}, nil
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
	if row != sent || !core.IsEffectDispatchable(effectRecord(row), s.Store.Clock.Now()) {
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

// ApproveEffect 使用 L0 内核密钥环签发 Ed25519 ApprovalProof，并在效果账本落盘批准凭证绑定。
func (s *Service) ApproveEffect(ctx context.Context, sid, effectID, approver string, command effect.ApprovalInput, ttl time.Duration) (effect.ApprovalProof, error) {
	if s == nil || s.Store == nil || s.Effects == nil || s.KernelKeys == nil {
		return effect.ApprovalProof{}, ErrExecutionConfiguration
	}
	if sid == "" || effectID == "" || approver == "" {
		return effect.ApprovalProof{}, ErrInvalid
	}
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return effect.ApprovalProof{}, err
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return effect.ApprovalProof{}, err
	}
	key := effect.Key{SessionID: sid, EffectID: effectID}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return effect.ApprovalProof{}, err
	}
	if command.RevocationEpoch != 0 && command.RevocationEpoch != row.AuthorizationEpoch {
		return effect.ApprovalProof{}, ErrInvalid
	}
	command.RevocationEpoch = row.AuthorizationEpoch
	deadline := row.ReconcileUntil
	if !command.RequiresPrepare {
		deadline, err = s.checkedApprovalDeadline(ctx, s.Store, st, row)
		if err != nil {
			return effect.ApprovalProof{}, err
		}
		if len(command.ParamsJSON) == 0 && len(row.ParamsJSON) > 0 {
			command.ParamsJSON = []byte(row.ParamsJSON)
		}
		if command.Projection == nil && len(row.SafetyProjectionProto) > 0 {
			proj := &v1.SafetyProjection{}
			if err := proto.Unmarshal([]byte(row.SafetyProjectionProto), proj); err != nil {
				return effect.ApprovalProof{}, fmt.Errorf("%w: invalid safety projection", ErrInvalid)
			}
			command.Projection = proj
		}
	}
	command.ApprovalTarget = approvalTarget(st, row, approver, command.RevocationEpoch)
	proof, err := s.EffectApproval.SignUntil(ctx, s.KernelKeys, command, ttl, deadline)
	if err != nil {
		return effect.ApprovalProof{}, err
	}
	verified, err := s.EffectApproval.VerifyApproval(ctx, s.KernelKeys, proof.Token, command)
	if err != nil {
		return effect.ApprovalProof{}, err
	}
	if _, err := s.Effects.Approve(ctx, key, verified); err != nil {
		return effect.ApprovalProof{}, err
	}
	return proof, nil
}

// ApprovalProofFromEffect 从持久化的 Effect 行构造供派发与重试校验使用的签名审批凭证。
func ApprovalProofFromEffect(row effect.Effect) effect.ApprovalProof {
	return effect.ApprovalProof{
		Token: row.ApprovalProofToken,
		ID:    row.ApprovalProofID,
	}
}

// AuthorizeEffectDispatch 为对账器重投已审批效果校验并构造 VerifiedApproval；无审批 ID 时直接放行。
func (s *Service) AuthorizeEffectDispatch(ctx context.Context, row effect.Effect) (effect.VerifiedApproval, error) {
	if row.ApprovalProofID == "" {
		return effect.VerifiedApproval{}, nil
	}
	if s == nil || s.Store == nil || s.KernelKeys == nil {
		return effect.VerifiedApproval{}, ErrExecutionConfiguration
	}
	st, err := s.Load(ctx, row.SessionID)
	if err != nil {
		return effect.VerifiedApproval{}, err
	}
	cmd, err := ApprovalInputFromEffect(st, row)
	if err != nil {
		return effect.VerifiedApproval{}, err
	}
	proof := ApprovalProofFromEffect(row)
	return s.EffectApproval.VerifyDispatch(ctx, s.KernelKeys, proof.Token, cmd)
}

// ApprovalInputFromEffect 从持久化的 Effect 行重建通用派发校验命令。
func ApprovalInputFromEffect(st *session.State, row effect.Effect) (effect.ApprovalInput, error) {
	cmd := effect.ApprovalInput{
		ApprovalTarget: approvalTarget(st, row, row.ApprovalApprover, row.ApprovalRevocationEpoch),
		ParamsJSON:     []byte(row.ParamsJSON),
	}
	if len(row.SafetyProjectionProto) > 0 {
		proj := &v1.SafetyProjection{}
		if err := proto.Unmarshal([]byte(row.SafetyProjectionProto), proj); err != nil {
			return effect.ApprovalInput{}, fmt.Errorf("%w: invalid safety projection", ErrInvalid)
		}
		cmd.Projection = proj
	}
	if row.PreparedCommand != "" || row.DisplayManifestJCS != "" || row.ResourceVersion != "" {
		if row.PreparedCommand == "" || row.DisplayManifestJCS == "" || row.ResourceVersion == "" || cmd.Projection == nil || row.ParamsJSON != "" {
			return effect.ApprovalInput{}, fmt.Errorf("%w: incomplete or ambiguous prepared command", ErrInvalid)
		}
		cmd.RequiresPrepare = true
		cmd.Prepared = &v1.PrepareResponse{
			ImmutableCommand: []byte(row.PreparedCommand), DisplayManifestJcs: []byte(row.DisplayManifestJCS),
			ResourceVersion: row.ResourceVersion, SafetyProjection: cmd.Projection,
		}
		cmd.ParamsJSON, cmd.Projection = nil, nil
	}
	return cmd, nil
}
