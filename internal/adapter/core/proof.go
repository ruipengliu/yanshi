package core

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
)

var (
	ErrReplayConflict   = errors.New("adapter: conflicting approval proof replay")
	ErrDispatchDeadline = fmt.Errorf("adapter: dispatch deadline passed; this delivery was not executed: %w", context.DeadlineExceeded)
)

// ReceiptDeduper 原子登记 (effectID, jti)。replay 为 true 时，接收方须沿用该效果的幂等键或已有回执。
// 生产实现须跨进程和重启保留登记，并禁止一个 jti 登记到不同效果。
type ReceiptDeduper interface {
	Claim(ctx context.Context, effectID, jti string, mode v1.IdempotencyMode) (replay bool, err error)
}

// MemDeduper 在进程内保留已消费的凭证。零值可用，重启会清空登记。
type MemDeduper struct {
	mu sync.Mutex
	// 凭证标识也是跨效果的唯一索引，登记值包含配对的效果标识。
	claims map[string]proofClaim
}

type proofClaim struct {
	effectID string
	mode     v1.IdempotencyMode
}

func (d *MemDeduper) Claim(ctx context.Context, effectID, jti string, mode v1.IdempotencyMode) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if effectID == "" || jti == "" || !validMode(mode) {
		return false, auth.ErrInvalidKernelToken
	}
	if prior, ok := d.claims[jti]; ok {
		const keyed = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		if prior.effectID != effectID || prior.mode != keyed || mode != keyed {
			return false, ErrReplayConflict
		}
		return true, nil
	}
	if d.claims == nil {
		d.claims = make(map[string]proofClaim)
	}
	d.claims[jti] = proofClaim{effectID, mode}
	return false, nil
}

func validMode(mode v1.IdempotencyMode) bool {
	return mode >= v1.IdempotencyMode_IDEMPOTENCY_MODE_UNSPECIFIED && mode <= v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
}

type ProofGuard struct {
	Approval effect.Approval
	Verifier effect.ProofVerifier
	Deduper  ReceiptDeduper
}

type proofVerifierFunc func(string, string, auth.ApprovalProofBinding) (auth.KernelTokenLifetime, error)

func (f proofVerifierFunc) VerifyApprovalProof(token, domain string, b auth.ApprovalProofBinding) (auth.KernelTokenLifetime, error) {
	return f(token, domain, b)
}

// Authorize 在接收方开始执行之前调用。spec 与 command 由受信目录、实际命令和当前审批状态构造。
// replay 为 true 表示允许复用凭证，调用方仍须按 effect_id 对实际执行去重。
func (g ProofGuard) Authorize(ctx context.Context, req *v1.DispatchRequest, spec *v1.AdapterCapabilitySpec, command effect.ApprovalInput) (bool, error) {
	if req == nil || spec == nil || g.Verifier == nil || g.Deduper == nil || req.CapabilityProof == "" ||
		len(req.ProtoReflect().GetUnknown()) != 0 || !validMode(spec.IdempotencyMode) ||
		req.EffectId != command.EffectID || req.CapabilityId != command.CapabilityID || req.CapabilityId != spec.CapabilityId ||
		req.CapabilityVersion != command.CapabilityVersion || req.CapabilityVersion != spec.CapabilityVersion ||
		command.RequiresPrepare != spec.RequiresPrepare || req.Deadline.CheckValid() != nil {
		return false, auth.ErrInvalidKernelToken
	}
	c := g.Approval.Clock
	if c == nil {
		c = clock.Real{}
	}
	deadline := req.Deadline.AsTime()
	if !c.Now().Before(deadline) {
		return false, ErrDispatchDeadline
	}
	var life auth.KernelTokenLifetime
	verify := proofVerifierFunc(func(token, domain string, binding auth.ApprovalProofBinding) (auth.KernelTokenLifetime, error) {
		if req.ParamsSha256 != binding.ParamsSHA256 {
			return auth.KernelTokenLifetime{}, auth.ErrInvalidKernelToken
		}
		var err error
		life, err = g.Verifier.VerifyApprovalProof(token, domain, binding)
		return life, err
	})
	if _, err := g.Approval.VerifyExecution(ctx, verify, req.CapabilityProof, command); err != nil {
		return false, err
	}
	if err := checkExecutionTime(c.Now(), deadline, life); err != nil {
		return false, err
	}
	replay, err := g.Deduper.Claim(ctx, req.EffectId, life.JTI, spec.IdempotencyMode)
	if err != nil {
		return false, err
	}
	if err := checkExecutionTime(c.Now(), deadline, life); err != nil {
		return false, err
	}
	return replay, nil
}

func checkExecutionTime(now, deadline time.Time, life auth.KernelTokenLifetime) error {
	if !now.Before(deadline) {
		return ErrDispatchDeadline
	}
	if now.Before(life.IssuedAt) || !now.Before(life.ExpiresAt) {
		return auth.ErrInvalidKernelToken
	}
	return nil
}
