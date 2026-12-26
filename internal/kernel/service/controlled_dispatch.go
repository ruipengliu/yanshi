package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// ControlledDispatchOptions 的非空身份和策略字段只用于核对账本与提案固化的值。
type ControlledDispatchOptions struct {
	Audience, ReceiverID, Operation, PolicyVersion string
	MaxProofTTL                                    time.Duration
}

func dispatchDeadline(row effect.Effect) time.Time {
	if row.DeliveryNo >= 2 {
		return row.RetryDeadline()
	}
	return row.ReconcileUntil
}

func dispatchable(row effect.Effect, now time.Time) bool {
	return row.DispatchStage == effect.DispatchStarted && row.CancelDisposition == effect.CancelNone &&
		row.OutcomeKnowledge == effect.Pending && row.DeliveryNo > 0 && row.DispatchEpoch > 0 &&
		now.Before(row.ReconcileUntil)
}

func (s *Service) controlledCommand(ctx context.Context, st *session.State, row effect.Effect) (effect.ApprovalInput, error) {
	if s.ResolveEffect == nil {
		return effect.ApprovalInput{}, ErrExecutionConfiguration
	}
	if isBudgetedEffect(row.EffectID) {
		if _, err := s.checkEffectBudgetForDispatchWith(ctx, st, row); err != nil {
			return effect.ApprovalInput{}, err
		}
	}
	cmd, err := ApprovalInputFromEffect(st, row)
	if err != nil {
		return effect.ApprovalInput{}, err
	}
	if !cmd.RequiresPrepare && (len(cmd.ParamsJSON) == 0 || cmd.Projection == nil) {
		return effect.ApprovalInput{}, ErrInvalid
	}
	if _, err := s.checkEffectDisclosureWith(ctx, st, row, row.AdapterID, cmd, nil); err != nil {
		return effect.ApprovalInput{}, err
	}
	return cmd, nil
}

// 签发与复核共用同一套绑定规则。会话序号取自提案时的披露记录，避免后续事件改变许可。
func executionBinding(st *session.State, row effect.Effect, d *disclosureBinding) (auth.ExecutionProofBinding, []string, error) {
	labels := slices.Clone(d.Taint.Labels)
	slices.Sort(labels)
	labels = slices.Compact(labels)
	digest, err := auth.ComputeDataLabelsSHA256(labels)
	if err != nil {
		return auth.ExecutionProofBinding{}, nil, err
	}
	if row.DispatchEpoch < 0 || row.DeliveryNo < 0 {
		return auth.ExecutionProofBinding{}, nil, effect.ErrInvalid
	}
	return auth.ExecutionProofBinding{
		ProtocolVersion: 1, Audience: row.AdapterID,
		BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
		SessionID: st.SessionID, ExecID: row.ExecID, EffectID: row.EffectID,
		AdapterID: row.AdapterID, ReceiverID: cmp.Or(d.ReceiverID, row.Recipient),
		Recipient: row.Recipient, Resource: row.Resource, Operation: cmp.Or(d.Operation, row.CapabilityID),
		CapabilityID: row.CapabilityID, CapabilityVersion: row.CapabilityVersion,
		CanonicalizerVersion: cmp.Or(d.CanonicalizerVersion, "jcs-v1"), PolicyVersion: cmp.Or(d.PolicyVersion, "v1"),
		ParamsSHA256: row.ParamsSHA256, ProjectionSHA256: row.ProjectionSHA256, DataLabelsSHA256: digest,
		SessionSeq: d.SessionSeq, DispatchEpoch: uint64(row.DispatchEpoch), DeliveryNo: uint64(row.DeliveryNo),
		Deadline: dispatchDeadline(row), RevocationEpoch: row.AuthorizationEpoch,
		ApprovalRequired: row.ApprovalProofID != "", ApprovalJTI: row.ApprovalProofID,
	}, labels, nil
}

// BuildControlledDispatch 从已开始派发的账本行恢复命令。只签发本次执行许可，绝不续签审批。
func (s *Service) BuildControlledDispatch(ctx context.Context, key effect.Key, opts ControlledDispatchOptions) (*v2.ControlledDispatch, error) {
	if s == nil || s.Store == nil || s.Store.Clock == nil || s.Effects == nil || s.KernelKeys == nil {
		return nil, ErrExecutionConfiguration
	}
	if err := s.checkExecutionDeletion(ctx, key.SessionID); err != nil {
		return nil, err
	}
	st, err := s.Load(ctx, key.SessionID)
	if err != nil {
		return nil, err
	}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	now := s.Store.Clock.Now()
	if !executionSourceRunOpen(st, st.Executions.Get(row.ExecID)) || row.Key != key || !dispatchable(row, now) || row.AuthorizationEpoch == 0 ||
		(row.DeliveryNo >= 2 && (row.IdempotencyMode != v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY || !now.Before(row.RetryDeadline()))) {
		return nil, effect.ErrTransition
	}
	cmd, err := s.controlledCommand(ctx, st, row)
	if err != nil {
		return nil, err
	}
	d, err := decodeDisclosure(st.EffectStates.Get(key.EffectID).Disclosure)
	if err != nil {
		return nil, err
	}
	b, labels, err := executionBinding(st, row, d)
	if err != nil {
		return nil, err
	}
	if (opts.Audience != "" && opts.Audience != b.Audience) ||
		(opts.ReceiverID != "" && opts.ReceiverID != b.ReceiverID) ||
		(opts.Operation != "" && opts.Operation != b.Operation) ||
		(opts.PolicyVersion != "" && opts.PolicyVersion != b.PolicyVersion) {
		return nil, ErrInvalid
	}
	digests, err := s.EffectApproval.Bind(ctx, cmd)
	if err != nil {
		return nil, err
	}
	if b.ParamsSHA256 != digests.ParamsSHA256 || b.ProjectionSHA256 != digests.ProjectionSHA256 {
		return nil, effect.ErrInvalid
	}

	ttl := min(cmp.Or(opts.MaxProofTTL, auth.DefaultExecutionProofMaxTTL), auth.DefaultExecutionProofMaxTTL)
	expires := now.Add(ttl)
	if b.Deadline.Before(expires) {
		expires = b.Deadline
	}
	a := &v2.Authorization{RevocationEpoch: b.RevocationEpoch}
	if b.ApprovalRequired {
		life, err := s.KernelKeys.VerifyApprovalProof(row.ApprovalProofToken, b.BusinessLine, auth.ApprovalProofBinding{
			Audience: b.Audience, EffectID: b.EffectID, CapabilityVersion: b.CapabilityVersion, Resource: b.Resource,
			ParamsSHA256: b.ParamsSHA256, ProjectionSHA256: b.ProjectionSHA256, Approver: row.ApprovalApprover, RevocationEpoch: b.RevocationEpoch,
		})
		if err != nil {
			return nil, err
		}
		if life.JTI != b.ApprovalJTI || row.ApprovalRevocationEpoch != b.RevocationEpoch {
			return nil, auth.ErrInvalidKernelToken
		}
		if life.ExpiresAt.Before(expires) {
			expires = life.ExpiresAt
		}
		a.Approval = &v2.Authorization_Approved{Approved: &v2.ApprovedExecution{ApprovalProof: row.ApprovalProofToken, Approver: row.ApprovalApprover}}
	} else {
		a.Approval = &v2.Authorization_Exempt{Exempt: &v2.ExemptExecution{}}
	}
	expires = time.Unix(expires.Unix(), 0).UTC()
	if !expires.After(now) {
		return nil, auth.ErrExecutionExpired
	}
	jti, err := executionID("eprf", key.SessionID, key.EffectID, fmt.Sprintf("%d:%d:%d", row.DispatchEpoch, row.DeliveryNo, now.UnixNano()))
	if err != nil {
		return nil, err
	}
	a.ExecutionProof, err = s.KernelKeys.SignExecutionProof(b.BusinessLine, b, auth.KernelTokenLifetime{JTI: jti, IssuedAt: now, ExpiresAt: expires})
	if err != nil {
		return nil, err
	}

	c := &v2.BoundCommand{SessionId: b.SessionID, ExecId: b.ExecID, BusinessLine: b.BusinessLine, EndUser: b.EndUser,
		AdapterId: b.AdapterID, ReceiverId: b.ReceiverID, Recipient: b.Recipient, Resource: b.Resource, Operation: b.Operation,
		CanonicalizerVersion: b.CanonicalizerVersion, ProjectionSha256: b.ProjectionSHA256, SessionSeq: b.SessionSeq, DataLabels: labels, PolicyVersion: b.PolicyVersion}
	if cmd.RequiresPrepare {
		c.Payload = &v2.BoundCommand_Prepared{Prepared: cmd.Prepared}
	} else {
		c.Payload = &v2.BoundCommand_Json{Json: &v2.JsonCommand{ParamsJson: cmd.ParamsJSON, SafetyProjection: cmd.Projection}}
	}
	dispatch := &v2.ControlledDispatch{ProtocolVersion: b.ProtocolVersion, Command: c, Authorization: a,
		Request: &v2.DispatchRequest{EffectId: b.EffectID, DeliveryNo: b.DeliveryNo, DispatchEpoch: b.DispatchEpoch,
			CapabilityId: b.CapabilityID, CapabilityVersion: b.CapabilityVersion, ParamsSha256: b.ParamsSHA256, Deadline: timestamppb.New(b.Deadline)}}
	if err := v2.ValidateControlledDispatch(dispatch); err != nil {
		return nil, err
	}
	return dispatch, nil
}

type ExecutionCallerKind uint8

const (
	CallerNode ExecutionCallerKind = iota + 1
	CallerAdapter
	DefaultExecutionCheckWindow = 2 * time.Second
)

// ExecutionCaller 只由网关根据已认证主体构造。
type ExecutionCaller struct {
	Kind                          ExecutionCallerKind
	BusinessLine, EndUser, NodeID string
	// ReceiverID 仅由已认证的令牌声明或 mTLS 提供，禁止从未认证的 HTTP 请求头读取。
	ReceiverID   string
	Unrestricted bool
}

func (c ExecutionCaller) allowed(st *session.State, row effect.Effect, receiver string) bool {
	switch c.Kind {
	case CallerNode:
		return c.BusinessLine == st.Created.BusinessLine && c.EndUser == st.Created.EndUser && c.NodeID != "" && c.NodeID == row.Recipient && row.AdapterID == effect.NodeAdapterID
	case CallerAdapter:
		return row.AdapterID != effect.NodeAdapterID && (c.Unrestricted || c.BusinessLine == st.Created.BusinessLine) &&
			(c.ReceiverID == "" || c.ReceiverID == receiver)
	}
	return false
}

// 披露回调故障也包装了 ErrDenied，账本回写可能合并清理错误。
// 只有全部原因都属于当前步骤的已知拒绝时，才能对外返回裁决。
func onlyCheckErrors(err error, known ...error) bool {
	// 缺少同意和来源已撤回是权威查询的否定结果，其他回调失败仍须逐项核对。
	// 先解包单层包装并检查当前节点自身，避免 errors.As 越过 errors.Join 吞掉并列故障。
	if cause := errors.Unwrap(err); cause != nil {
		return onlyCheckErrors(cause, known...)
	}
	if reflect.TypeOf(err) == reflect.TypeFor[*policy.DisclosureFailure]() {
		var failure *policy.DisclosureFailure
		if errors.As(err, &failure) && failure != nil && onlyCheckErrors(failure.Cause, policy.ErrWithdrawn) {
			return slices.ContainsFunc(known, func(target error) bool { return errors.Is(target, policy.ErrDenied) })
		}
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		for _, cause := range causes {
			if !onlyCheckErrors(cause, known...) {
				return false
			}
		}
		return len(causes) > 0
	}
	return slices.ContainsFunc(known, func(target error) bool { return errors.Is(err, target) })
}

// CheckExecution 按权威状态重新构造全部绑定，原子消费一次投递。基础设施故障不构成拒绝裁决。
func (s *Service) CheckExecution(ctx context.Context, req *v2.ExecutionCheckRequest, caller ExecutionCaller) (resp *v2.ExecutionCheckResponse, err error) {
	start := time.Now()
	var denialReason string
	defer func() {
		kind := "adapter"
		if caller.Kind == CallerNode {
			kind = "node"
		}
		outcome, reason := "denied", denialReason
		if err != nil {
			outcome, reason = "error", "error"
		} else if resp.GetAuthorized() {
			outcome, reason = "authorized", "none"
		}
		metrics.RecordControlledCheck(kind, outcome, reason, metrics.Since(start))
	}()
	deny := func(code string, err error, known ...error) (*v2.ExecutionCheckResponse, error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil && !onlyCheckErrors(err, known...) {
			return nil, err
		}
		if denialReason == "" {
			denialReason = checkRejectionReason(code, err)
		}
		return &v2.ExecutionCheckResponse{RequestId: req.GetRequestId(), RejectionCode: code}, nil
	}
	proofFailure := func(err error) (*v2.ExecutionCheckResponse, error) {
		code := "invalid_proof"
		switch {
		case errors.Is(err, auth.ErrExecutionExpired):
			code = "execution_proof_expired"
		case errors.Is(err, auth.ErrApprovalExpired):
			code = "approval_proof_expired"
		}
		return deny(code, err, auth.ErrInvalidKernelToken, effect.ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.GetSessionId() == "" || req.GetEffectId() == "" || req.GetExecutionProof() == "" || req.GetDispatchEpoch() == 0 || req.GetDeliveryNo() == 0 || len(req.ProtoReflect().GetUnknown()) != 0 {
		return deny("invalid_request", nil)
	}
	if s == nil || s.Store == nil || s.Store.Clock == nil || s.Effects == nil || s.KernelKeys == nil {
		return nil, ErrExecutionConfiguration
	}
	key := effect.Key{SessionID: req.SessionId, EffectID: req.EffectId}
	if err := s.checkExecutionDeletion(ctx, key.SessionID); err != nil {
		return deny("session_deleted", err, session.ErrGone, ErrNotFound, shard.ErrInvalidID)
	}
	st, err := s.Load(ctx, key.SessionID)
	if err != nil {
		return deny("session_deleted", err, session.ErrGone, ErrNotFound)
	}
	row, err := s.Effects.Get(ctx, key)
	if errors.Is(err, effect.ErrDeleted) {
		return deny("session_deleted", err, effect.ErrDeleted)
	}
	if err != nil || row.Key != key {
		return deny("effect_not_found", err, effect.ErrNotFound)
	}
	if st.Closed != nil {
		return deny("session_closed", nil)
	}
	if !executionSourceRunOpen(st, st.Executions.Get(row.ExecID)) {
		return deny("execution_closed", nil)
	}
	d, err := decodeDisclosure(st.EffectStates.Get(key.EffectID).Disclosure)
	if err != nil {
		return deny("policy_denied", err, policy.ErrDenied)
	}
	if !caller.allowed(st, row, cmp.Or(d.ReceiverID, row.Recipient)) {
		return deny("caller_forbidden", nil)
	}
	checkedAt := s.Store.Clock.Now()
	if !dispatchable(row, checkedAt) {
		switch {
		case row.CancelDisposition != effect.CancelNone:
			denialReason = "cancelled"
		case !checkedAt.Before(row.ReconcileUntil):
			denialReason = "expired"
		}
		return deny("effect_not_dispatchable", nil)
	}
	if row.DispatchEpoch < 0 || row.DeliveryNo < 0 || uint64(row.DispatchEpoch) != req.DispatchEpoch || uint64(row.DeliveryNo) != req.DeliveryNo {
		return deny("delivery_mismatch", nil)
	}

	if row.ApprovalProofID != "" && row.ApprovalRevocationEpoch != row.AuthorizationEpoch {
		denialReason = "revoked"
		return deny("invalid_proof", nil)
	}
	cmd, err := s.controlledCommand(ctx, st, row)
	if err != nil {
		return deny("policy_denied", err, policy.ErrDenied, usage.ErrBudgetExceeded, usage.ErrBudgetConflict,
			moderation.ErrRejected, ErrConflict, ErrInvalid)
	}
	b, _, err := executionBinding(st, row, d)
	if err != nil {
		return proofFailure(err)
	}
	permit, err := s.EffectApproval.VerifyControlledExecution(ctx, s.KernelKeys, effect.ControlledExecutionInput{
		Domain: b.BusinessLine, Binding: b, ExecutionToken: req.ExecutionProof, ApprovalToken: row.ApprovalProofToken, ApprovalInput: cmd,
	})
	if err != nil {
		return proofFailure(err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	consumed, err := s.Effects.ConsumeExecution(ctx, key, permit)
	if err != nil {
		switch {
		case errors.Is(err, effect.ErrReplay):
			return deny("delivery_already_consumed", err, effect.ErrReplay)
		case errors.Is(err, effect.ErrDeleted):
			return deny("session_deleted", err, effect.ErrDeleted)
		case errors.Is(err, effect.ErrTransition):
			return deny("effect_not_dispatchable", err, effect.ErrTransition)
		default:
			return proofFailure(err)
		}
	}
	if err := s.checkExecutionDeletion(ctx, key.SessionID); err != nil {
		return deny("session_deleted", err, session.ErrGone, ErrNotFound, shard.ErrInvalidID)
	}
	// 消费与事件投影分属不同存储。复查期间关闭的会话和执行，已消费的序号不回退。
	current, err := s.Load(ctx, key.SessionID)
	if err != nil {
		return deny("session_deleted", err, session.ErrGone, ErrNotFound)
	}
	if current.Closed != nil {
		return deny("session_closed", nil)
	}
	if !executionSourceRunOpen(current, current.Executions.Get(row.ExecID)) {
		return deny("execution_closed", nil)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := s.Store.Clock.Now()
	until := now.Add(DefaultExecutionCheckWindow)
	if permit.ExecutionExpiresAt().Before(until) {
		until = permit.ExecutionExpiresAt()
	}
	if b.Deadline.Before(until) {
		until = b.Deadline
	}
	if !now.Before(until) {
		return deny("execution_proof_expired", nil)
	}
	return &v2.ExecutionCheckResponse{RequestId: req.RequestId, Authorized: true, RevocationEpoch: consumed.AuthorizationEpoch, ValidUntil: timestamppb.New(until.UTC())}, nil
}

func checkRejectionReason(code string, err error) string {
	if errors.Is(err, policy.ErrWithdrawn) {
		return "revoked"
	}
	switch code {
	case "effect_not_found":
		return "not_found"
	case "session_deleted":
		return "deleted"
	case "session_closed", "execution_closed":
		return "closed"
	case "execution_proof_expired", "approval_proof_expired":
		return "expired"
	case "delivery_already_consumed":
		return "replayed"
	case "caller_forbidden", "delivery_mismatch":
		return "mismatch"
	default:
		return "invalid"
	}
}
