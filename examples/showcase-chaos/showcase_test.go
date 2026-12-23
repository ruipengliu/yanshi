package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func signProof(t *testing.T, priv ed25519.PrivateKey, kid, domain string, b adapter.ApprovalProofBinding, jti string, now time.Time) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]any{"alg": "EdDSA", "typ": "JWT", "kid": kid})
	claims, _ := json.Marshal(map[string]any{
		"purpose":            adapter.PurposeApprovalProof,
		"domain":             domain,
		"iat":                now.Add(-time.Second).Unix(),
		"exp":                now.Add(time.Minute).Unix(),
		"jti":                jti,
		"aud":                []string{b.Audience},
		"effect_id":          b.EffectID,
		"capability_version": b.CapabilityVersion,
		"resource":           b.Resource,
		"params_sha256":      b.ParamsSHA256,
		"projection_sha256":  b.ProjectionSHA256,
		"approver":           b.Approver,
		"revocation_epoch":   b.RevocationEpoch,
	})
	signing := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(claims)
	sig := ed25519.Sign(priv, []byte(signing))
	return signing + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestShowcaseChaosFailClosedAndZeroDoubleExecution(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	jwks := adapter.JWKS{Keys: []adapter.JWK{{
		Kty: "OKP", Crv: "Ed25519", Alg: "EdDSA", Use: "sig", KID: "demo-k1",
		X: base64.RawURLEncoding.EncodeToString(pub), Purpose: adapter.PurposeApprovalProof, Domain: "demo",
	}}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jwks)
	}))
	defer srv.Close()

	prepared, err := preparedPayment(250)
	if err != nil {
		t.Fatal(err)
	}
	cmd := adapter.CommandInput{
		SessionID:         "ses_demo",
		EffectID:          "eff_pay_1",
		Audience:          "payments",
		Domain:            "demo",
		CapabilityID:      "pay.transfer",
		CapabilityVersion: "v1",
		Recipient:         "bank:acct-demo",
		Resource:          "acct-demo",
		Approver:          "end_user:alice",
		RevocationEpoch:   1,
		RequiresPrepare:   true,
		Prepared:          prepared,
	}
	digests, err := adapter.ComputeDigestBinding(cmd)
	if err != nil {
		t.Fatal(err)
	}
	spec := &v2.AdapterCapabilitySpec{
		CapabilityId:      "pay.transfer",
		CapabilityVersion: "v1",
		IdempotencyMode:   v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
		RequiresPrepare:   true,
	}
	pa := &ProtectedAdapter{
		Guard: &adapter.ProofGuard{
			Now:      func() time.Time { return now },
			Verifier: adapter.NewJWKSVerifier(srv.URL, srv.Client(), func() time.Time { return now }, 0),
			Deduper:  &adapter.MemDeduper{},
		},
		Spec:   spec,
		Ledger: NewPaymentLedger(),
	}

	// 1. Unapproved / missing proof fails closed with zero side effects.
	badReq := &v2.DispatchRequest{
		EffectId:          cmd.EffectID,
		CapabilityId:      cmd.CapabilityID,
		CapabilityVersion: cmd.CapabilityVersion,
		ParamsSha256:      digests.ParamsSHA256,
		Deadline:          timestamppb.New(now.Add(30 * time.Second)),
	}
	if _, _, err := pa.Dispatch(t.Context(), badReq, cmd, false); err == nil {
		t.Fatal("expected unapproved dispatch to fail closed")
	}
	if pa.Ledger.ExecutionCount(cmd.EffectID) != 0 {
		t.Fatal("unapproved dispatch must never execute side effect")
	}

	// 2. Valid approval proof with simulated transport drop ("Outcome Unknown").
	proof := signProof(t, priv, "demo-k1", "demo", adapter.ApprovalProofBinding{
		Audience:          cmd.Audience,
		EffectID:          cmd.EffectID,
		CapabilityVersion: cmd.CapabilityVersion,
		Resource:          cmd.Resource,
		ParamsSHA256:      digests.ParamsSHA256,
		ProjectionSHA256:  digests.ProjectionSHA256,
		Approver:          cmd.Approver,
		RevocationEpoch:   cmd.RevocationEpoch,
	}, "jti-demo-1", now)
	req := &v2.DispatchRequest{
		EffectId:          cmd.EffectID,
		CapabilityId:      cmd.CapabilityID,
		CapabilityVersion: cmd.CapabilityVersion,
		CapabilityProof:   proof,
		ParamsSha256:      digests.ParamsSHA256,
		Deadline:          timestamppb.New(now.Add(30 * time.Second)),
	}
	if _, replay, err := pa.Dispatch(t.Context(), req, cmd, true); err == nil || replay {
		t.Fatalf("expected simulated drop error with replay=false, got replay=%v err=%v", replay, err)
	}

	// 3. Replaying the exact same keyed-retry proof reconciles safely with zero double-execution.
	res, replay, err := pa.Dispatch(t.Context(), req, cmd, false)
	if err != nil || !replay || res != "reconciled:eff_pay_1" {
		t.Fatalf("expected safe reconciliation replay, got res=%q replay=%v err=%v", res, replay, err)
	}
	if got := pa.Ledger.ExecutionCount(cmd.EffectID); got != 1 {
		t.Fatalf("expected exactly 1 execution across drop + replay, got %d", got)
	}
}
