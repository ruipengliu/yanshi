package effect_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestVerifyControlledExecution(t *testing.T) {
	ctx := t.Context()
	a, keys, cmd, c := approvalFixture(t)
	must(t, keys.GenerateKey(auth.PurposeExecutionProof, cmd.Domain, "execution"))
	must(t, keys.GenerateKey(auth.PurposeExecutionProof, "other", "other-execution"))
	bound, err := a.Bind(ctx, cmd)
	must(t, err)
	proof, err := a.Sign(ctx, keys, cmd, 30*time.Second)
	must(t, err)
	labels, err := auth.ComputeDataLabelsSHA256(nil)
	must(t, err)
	b := auth.ExecutionProofBinding{
		ProtocolVersion: 1, Audience: cmd.Audience, BusinessLine: "line", EndUser: "user",
		SessionID: cmd.SessionID, ExecID: "exec", EffectID: cmd.EffectID, AdapterID: "adapter",
		ReceiverID: "receiver", Recipient: cmd.Recipient, Resource: cmd.Resource, Operation: "refund",
		CapabilityID: cmd.CapabilityID, CapabilityVersion: cmd.CapabilityVersion, CanonicalizerVersion: "jcs",
		ParamsSHA256: bound.ParamsSHA256, ProjectionSHA256: bound.ProjectionSHA256,
		PolicyVersion: "v1", DataLabelsSHA256: labels, DispatchEpoch: 1, DeliveryNo: 1, SessionSeq: 1,
		RevocationEpoch: cmd.RevocationEpoch, Deadline: c.Now().Add(time.Minute),
		ApprovalRequired: true, ApprovalJTI: proof.ID,
	}
	sign := func(t *testing.T, domain string, binding auth.ExecutionProofBinding, ttl time.Duration) effect.ControlledExecutionInput {
		t.Helper()
		token, err := keys.SignExecutionProof(domain, binding, auth.KernelTokenLifetime{
			JTI: "execution-id", IssuedAt: c.Now(), ExpiresAt: c.Now().Add(ttl),
		})
		must(t, err)
		return effect.ControlledExecutionInput{Domain: domain, Binding: binding, ExecutionToken: token,
			ApprovalToken: proof.Token, ApprovalInput: cmd}
	}
	valid := sign(t, cmd.Domain, b, 30*time.Second)
	permit, err := a.VerifyControlledExecution(ctx, keys, valid)
	must(t, err)

	// 两张凭证分别验签都能通过，组合后仍须拒绝不同的授权范围。
	for name, change := range map[string]func(*auth.ExecutionProofBinding){
		"approval_jti": func(b *auth.ExecutionProofBinding) { b.ApprovalJTI += "x" },
		"audience":     func(b *auth.ExecutionProofBinding) { b.Audience += "x" },
		"effect":       func(b *auth.ExecutionProofBinding) { b.EffectID += "x" },
		"session":      func(b *auth.ExecutionProofBinding) { b.SessionID += "x" },
		"recipient":    func(b *auth.ExecutionProofBinding) { b.Recipient += "x" },
		"capability":   func(b *auth.ExecutionProofBinding) { b.CapabilityID += "x" },
		"version":      func(b *auth.ExecutionProofBinding) { b.CapabilityVersion += "x" },
		"resource":     func(b *auth.ExecutionProofBinding) { b.Resource += "x" },
		"params":       func(b *auth.ExecutionProofBinding) { b.ParamsSHA256 = strings.Repeat("a", 64) },
		"projection":   func(b *auth.ExecutionProofBinding) { b.ProjectionSHA256 = strings.Repeat("b", 64) },
		"revocation":   func(b *auth.ExecutionProofBinding) { b.RevocationEpoch++ },
	} {
		t.Run(name, func(t *testing.T) {
			other := b
			change(&other)
			in := sign(t, cmd.Domain, other, time.Second)
			if _, err := a.VerifyControlledExecution(ctx, keys, in); !errors.Is(err, auth.ErrInvalidKernelToken) {
				t.Fatalf("mismatched proofs: %v", err)
			}
		})
	}

	reject := func(name string, ring *auth.KernelKeyring, in effect.ControlledExecutionInput) {
		t.Helper()
		got, err := a.VerifyControlledExecution(ctx, ring, in)
		if err == nil || got.ExecutionJTI() != "" {
			t.Fatalf("%s: expected rejection without permit, got %v", name, err)
		}
	}
	reject("nil keyring", nil, valid)
	reject("different domains", keys, sign(t, "other", b, time.Second))
	reject("outlives approval", keys, sign(t, cmd.Domain, b, 31*time.Second))
	bad := valid
	bad.Binding.ProtocolVersion++
	reject("protocol", keys, bad)
	bad = valid
	bad.Domain = ""
	reject("domain", keys, bad)
	bad = valid
	bad.ExecutionToken = ""
	reject("missing execution token", keys, bad)
	bad.ExecutionToken = proof.Token
	reject("wrong key purpose", keys, bad)
	bad = valid
	bad.ApprovalToken = ""
	reject("missing approval", keys, bad)
	bad = valid
	bad.ApprovalInput = effect.ApprovalInput{}
	reject("missing command", keys, bad)

	// 同一效果的其余绑定完全相同，账本未记录审批时也不得消费审批分支。
	ledger := effect.NewLedger(memstore.New(memstore.Options{Now: c.Now}).CoreStores().Effects, c, nil)
	e, err := ledger.Create(ctx, effect.Effect{
		Key: cmd.Key, ExecID: b.ExecID, AdapterID: b.AdapterID, CapabilityID: b.CapabilityID,
		CapabilityVersion: b.CapabilityVersion, Recipient: b.Recipient, Resource: b.Resource,
		ParamsSHA256: b.ParamsSHA256, ProjectionSHA256: b.ProjectionSHA256,
		DispatchStage: effect.Ready, ReconcileUntil: c.Now().Add(time.Hour),
	})
	must(t, err)
	_, err = ledger.MarkDispatchStarted(ctx, e.Key, effect.Dispatch{})
	must(t, err)
	if _, err := ledger.ConsumeExecution(ctx, e.Key, permit); !errors.Is(err, auth.ErrInvalidKernelToken) {
		t.Fatalf("approved permit for exempt effect: %v", err)
	}
	approvedPermit := permit

	b.ApprovalRequired, b.ApprovalJTI, b.Deadline = false, "", c.Now().Add(time.Second)
	exempt := sign(t, cmd.Domain, b, time.Second)
	reject("unexpected approval", keys, exempt)
	exempt.ApprovalToken, exempt.ApprovalInput = "", effect.ApprovalInput{}
	bad = exempt
	bad.Binding.ApprovalJTI = proof.ID
	reject("unexpected approval JTI", keys, bad)
	permit, err = a.VerifyControlledExecution(ctx, keys, exempt)
	must(t, err)
	c.Advance(time.Second)
	if _, err := ledger.ConsumeExecution(ctx, e.Key, permit); !errors.Is(err, auth.ErrExecutionExpired) {
		t.Fatalf("consumed at deadline: %v", err)
	}
	// 已过期但审批分支不匹配时，必须报绑定错误而非正常过期。
	c.Advance(time.Minute)
	if _, err := ledger.ConsumeExecution(ctx, e.Key, approvedPermit); !errors.Is(err, auth.ErrInvalidKernelToken) || errors.Is(err, auth.ErrExecutionExpired) {
		t.Fatalf("expired approved permit for exempt effect: %v", err)
	}
}
