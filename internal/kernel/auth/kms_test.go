package auth_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	spikms "github.com/ruipengliu/yanshi/spi/kms"
)

type mockRemoteKMS struct {
	signCalls atomic.Int64
	keys      map[kmsScope]mockRemoteKey
}

type kmsScope struct {
	purpose spikms.Purpose
	domain  string
}

type mockRemoteKey struct {
	kid  string
	pub  ed25519.PublicKey
	priv ed25519.PrivateKey // 仅保存在模拟远端 KMS 内，不暴露给 KernelKeyring
}

func newMockRemoteKMS(t *testing.T, domain string) *mockRemoteKMS {
	t.Helper()
	m := &mockRemoteKMS{keys: make(map[kmsScope]mockRemoteKey)}
	for _, p := range []spikms.Purpose{spikms.PurposeStepToken, spikms.PurposeApprovalProof, spikms.PurposeExecutionProof} {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("generate key: %v", err)
		}
		m.keys[kmsScope{p, domain}] = mockRemoteKey{
			kid:  "hsm-" + string(p) + "-v1",
			pub:  pub,
			priv: priv,
		}
	}
	return m
}

func (m *mockRemoteKMS) ActiveKID(_ context.Context, purpose spikms.Purpose, domain string) (string, error) {
	k, ok := m.keys[kmsScope{purpose, domain}]
	if !ok {
		return "", spikms.ErrNoSigningKey
	}
	return k.kid, nil
}

func (m *mockRemoteKMS) Sign(_ context.Context, purpose spikms.Purpose, domain, kid string, payload []byte) ([]byte, error) {
	k, ok := m.keys[kmsScope{purpose, domain}]
	if !ok || k.kid != kid {
		return nil, spikms.ErrNoSigningKey
	}
	m.signCalls.Add(1)
	return ed25519.Sign(k.priv, payload), nil
}

func (m *mockRemoteKMS) Verify(_ context.Context, purpose spikms.Purpose, domain, kid string, payload, sig []byte) error {
	k, ok := m.keys[kmsScope{purpose, domain}]
	if !ok || k.kid != kid {
		return spikms.ErrUnknownKey
	}
	if !ed25519.Verify(k.pub, payload, sig) {
		return spikms.ErrInvalidSig
	}
	return nil
}

func (m *mockRemoteKMS) PublicKeys(_ context.Context) ([]spikms.PublicKey, error) {
	out := make([]spikms.PublicKey, 0, len(m.keys))
	for sc, k := range m.keys {
		out = append(out, spikms.PublicKey{
			KID:       k.kid,
			Purpose:   sc.purpose,
			Domain:    sc.domain,
			Algorithm: "EdDSA",
			Key:       k.pub,
		})
	}
	return out, nil
}

func (m *mockRemoteKMS) HasKeys(purpose spikms.Purpose) bool {
	for sc := range m.keys {
		if sc.purpose == purpose {
			return true
		}
	}
	return false
}

func (m *mockRemoteKMS) CanSign(purpose spikms.Purpose, domain string) bool {
	_, ok := m.keys[kmsScope{purpose, domain}]
	return ok
}

func TestKernelKeyringRemoteKMS(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := clock.NewFake(now)
	remote := newMockRemoteKMS(t, "acme")

	kr, err := auth.NewKernelKeyringFromKMS(clk, 5*time.Minute, remote)
	if err != nil {
		t.Fatalf("NewKernelKeyringFromKMS: %v", err)
	}
	if !kr.HasStepKeys() || !kr.HasExecutionKeys() {
		t.Fatalf("expected HasStepKeys and HasExecutionKeys to be true")
	}
	if !kr.CanSignStepToken("acme") || !kr.CanSignExecutionProof("acme") {
		t.Fatalf("expected CanSign* to be true for acme")
	}
	if kr.CanSignStepToken("other") {
		t.Fatalf("unexpected CanSignStepToken for unknown domain")
	}

	life := auth.KernelTokenLifetime{JTI: "jti-1", IssuedAt: now, ExpiresAt: now.Add(30 * time.Second)}
	stepBinding := auth.StepTokenBinding{
		Audience:     "model-gateway",
		ExecID:       "exe_1",
		ExecEpoch:    1,
		SessionID:    "ses_1",
		BusinessLine: "acme",
		EndUser:      "u1",
	}
	stepTok, err := kr.SignStepToken("acme", stepBinding, life)
	if err != nil {
		t.Fatalf("SignStepToken: %v", err)
	}
	if _, err := kr.VerifyStepToken(stepTok, "acme", stepBinding); err != nil {
		t.Fatalf("VerifyStepToken: %v", err)
	}

	digest := hex.EncodeToString(sha256.New().Sum(nil))
	apBinding := auth.ApprovalProofBinding{
		Audience:          "effect-approval",
		EffectID:          "eff_1",
		CapabilityVersion: "1",
		Resource:          "res://1",
		ParamsSHA256:      digest,
		ProjectionSHA256:  digest,
		Approver:          "u1",
		RevocationEpoch:   0,
	}
	apTok, err := kr.SignApprovalProof("acme", apBinding, life)
	if err != nil {
		t.Fatalf("SignApprovalProof: %v", err)
	}
	if _, err := kr.VerifyApprovalProof(apTok, "acme", apBinding); err != nil {
		t.Fatalf("VerifyApprovalProof: %v", err)
	}

	labelsDigest, err := auth.ComputeDataLabelsSHA256(nil)
	if err != nil {
		t.Fatalf("ComputeDataLabelsSHA256: %v", err)
	}
	execBinding := auth.ExecutionProofBinding{
		Audience:             "node",
		BusinessLine:         "acme",
		EndUser:              "u1",
		SessionID:            "ses_1",
		ExecID:               "exe_1",
		EffectID:             "eff_1",
		AdapterID:            "node",
		ReceiverID:           "node-1",
		Recipient:            "node-1",
		Resource:             "res://1",
		Operation:            "cap.op",
		CapabilityID:         "cap.op",
		CapabilityVersion:    "1",
		CanonicalizerVersion: "jcs-v1",
		ParamsSHA256:         digest,
		ProjectionSHA256:     digest,
		PolicyVersion:        "v1",
		DataLabelsSHA256:     labelsDigest,
		ProtocolVersion:      1,
		DispatchEpoch:        1,
		DeliveryNo:           1,
		SessionSeq:           1,
		RevocationEpoch:      0,
		Deadline:             now.Add(45 * time.Second),
	}
	execTok, err := kr.SignExecutionProof("acme", execBinding, life)
	if err != nil {
		t.Fatalf("SignExecutionProof: %v", err)
	}
	if _, err := kr.VerifyExecutionProof(execTok, "acme", execBinding); err != nil {
		t.Fatalf("VerifyExecutionProof: %v", err)
	}

	// 验证 JWKS 输出可被独立 KernelVerifier 校验全部三类凭据
	jwks := kr.JWKS()
	if len(jwks.Keys) != 3 {
		t.Fatalf("expected 3 JWKs, got %d", len(jwks.Keys))
	}
	verifier, err := auth.NewKernelVerifierFromJWKS(clk, 5*time.Minute, jwks)
	if err != nil {
		t.Fatalf("NewKernelVerifierFromJWKS: %v", err)
	}
	if _, err := verifier.VerifyStepToken(stepTok, "acme", stepBinding); err != nil {
		t.Fatalf("verifier.VerifyStepToken: %v", err)
	}
	if _, err := verifier.VerifyApprovalProof(apTok, "acme", apBinding); err != nil {
		t.Fatalf("verifier.VerifyApprovalProof: %v", err)
	}
	if _, err := verifier.VerifyExecutionProof(execTok, "acme", execBinding); err != nil {
		t.Fatalf("verifier.VerifyExecutionProof: %v", err)
	}
	if got := remote.signCalls.Load(); got != 3 {
		t.Fatalf("expected 3 remote KMS sign calls, got %d", got)
	}
}
