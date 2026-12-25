package effect

import (
	"context"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
)

// ControlledExecutionInput 的绑定来自本次投递。审批门控效果还须提供原审批凭证与命令。
type ControlledExecutionInput struct {
	Domain         string
	Binding        auth.ExecutionProofBinding
	ExecutionToken string
	ApprovalToken  string
	ApprovalInput  ApprovalInput
}

// VerifiedExecution 只能通过验签生成，消费时仍须在锁内复核当前账本。
type VerifiedExecution struct {
	binding       auth.ExecutionProofBinding
	executionLife auth.KernelTokenLifetime
	approval      VerifiedApproval
	hasApproval   bool
}

func (v VerifiedExecution) ExecutionJTI() string          { return v.executionLife.JTI }
func (v VerifiedExecution) ExecutionExpiresAt() time.Time { return v.executionLife.ExpiresAt.UTC() }
func (v VerifiedExecution) ApprovalJTI() string           { return v.binding.ApprovalJTI }
func (v VerifiedExecution) RevocationEpoch() uint64       { return v.binding.RevocationEpoch }

// VerifyControlledExecution 验证每次投递的执行许可，审批门控时同时核对原审批范围与有效期。
func (a Approval) VerifyControlledExecution(ctx context.Context, keys *auth.KernelKeyring, in ControlledExecutionInput) (VerifiedExecution, error) {
	b := in.Binding
	if keys == nil || in.Domain == "" || in.ExecutionToken == "" || b.ProtocolVersion != 1 {
		return VerifiedExecution{}, ErrInvalid
	}
	var approval VerifiedApproval
	if b.ApprovalRequired {
		if in.ApprovalToken == "" || in.ApprovalInput.Domain != in.Domain {
			return VerifiedExecution{}, auth.ErrInvalidKernelToken
		}
		var err error
		approval, err = a.VerifyExecution(ctx, keys, in.ApprovalToken, in.ApprovalInput)
		if err != nil {
			return VerifiedExecution{}, err
		}
		t := approval.target
		if b.ApprovalJTI != approval.life.JTI || b.Audience != t.Audience ||
			b.SessionID != t.SessionID || b.EffectID != t.EffectID || b.Recipient != t.Recipient ||
			b.CapabilityID != t.CapabilityID || b.CapabilityVersion != t.CapabilityVersion ||
			b.Resource != t.Resource || b.RevocationEpoch != t.RevocationEpoch ||
			b.ParamsSHA256 != approval.binding.ParamsSHA256 || b.ProjectionSHA256 != approval.binding.ProjectionSHA256 {
			return VerifiedExecution{}, auth.ErrInvalidKernelToken
		}
	} else if in.ApprovalToken != "" || b.ApprovalJTI != "" {
		return VerifiedExecution{}, auth.ErrInvalidKernelToken
	}
	life, err := keys.VerifyExecutionProof(in.ExecutionToken, in.Domain, b)
	if err != nil {
		return VerifiedExecution{}, err
	}
	if b.ApprovalRequired && life.ExpiresAt.After(approval.life.ExpiresAt) {
		return VerifiedExecution{}, auth.ErrInvalidKernelToken
	}
	return VerifiedExecution{binding: b, executionLife: life, approval: approval, hasApproval: b.ApprovalRequired}, nil
}

func (v VerifiedExecution) matches(e Effect, now time.Time) error {
	b := v.binding
	if v.executionLife.JTI == "" || now.Before(v.executionLife.IssuedAt) ||
		b.EffectID != e.EffectID || b.SessionID != e.SessionID || b.ExecID != e.ExecID ||
		b.AdapterID != e.AdapterID || b.Recipient != e.Recipient || b.Resource != e.Resource ||
		b.CapabilityID != e.CapabilityID || b.CapabilityVersion != e.CapabilityVersion ||
		b.ParamsSHA256 != e.ParamsSHA256 || b.ProjectionSHA256 != e.ProjectionSHA256 ||
		e.DispatchEpoch < 0 || e.DeliveryNo < 0 ||
		b.DispatchEpoch != uint64(e.DispatchEpoch) || b.DeliveryNo != uint64(e.DeliveryNo) ||
		e.AuthorizationEpoch == 0 || b.RevocationEpoch != e.AuthorizationEpoch {
		return auth.ErrInvalidKernelToken
	}
	if e.ApprovalProofID != "" {
		if !b.ApprovalRequired || !v.hasApproval || b.ApprovalJTI != e.ApprovalProofID {
			return auth.ErrInvalidKernelToken
		}
	} else if b.ApprovalRequired || v.hasApproval || b.ApprovalJTI != "" {
		return auth.ErrInvalidKernelToken
	}
	if !now.Before(b.Deadline) || !now.Before(v.executionLife.ExpiresAt) {
		return auth.ErrExecutionExpired
	}
	if e.ApprovalProofID != "" {
		return v.approval.matches(e, executionStage, now)
	}
	return nil
}
