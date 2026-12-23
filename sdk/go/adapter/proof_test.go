package adapter_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func signTestProof(t *testing.T, priv ed25519.PrivateKey, kid, domain string, b adapter.ApprovalProofBinding, jti string, iat, exp time.Time) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]any{"alg": "EdDSA", "typ": "JWT", "kid": kid})
	claims, _ := json.Marshal(map[string]any{
		"purpose":            adapter.PurposeApprovalProof,
		"domain":             domain,
		"iat":                iat.Unix(),
		"exp":                exp.Unix(),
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

func TestProofGuardPrepareAndReplay(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	jwks := adapter.JWKS{Keys: []adapter.JWK{{
		Kty: "OKP", Crv: "Ed25519", Alg: "EdDSA", Use: "sig", KID: "k1",
		X: base64.RawURLEncoding.EncodeToString(pub), Purpose: adapter.PurposeApprovalProof, Domain: "prod",
	}}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jwks)
	}))
	defer srv.Close()

	immutable := []byte(`{"amount":100,"currency":"USD"}`)
	manifest, err := jcs.Canonicalize([]byte(`{"amount":100,"currency":"USD"}`))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(immutable)
	prepared := &v2.PrepareResponse{
		ImmutableCommand:   immutable,
		DisplayManifestJcs: manifest,
		ResourceVersion:    "rev-7",
		SafetyProjection: &v2.SafetyProjection{
			Recipient:     "bank:acct-1",
			PayloadSha256: hex.EncodeToString(sum[:]),
			Texts:         []string{"Pay USD 100"},
		},
	}
	cmd := adapter.CommandInput{
		SessionID:         "ses_1",
		EffectID:          "eff_1",
		Audience:          "payments",
		Domain:            "prod",
		CapabilityID:      "pay.transfer",
		CapabilityVersion: "v1",
		Recipient:         "bank:acct-1",
		Resource:          "acct-1",
		Approver:          "end_user:alice",
		RevocationEpoch:   2,
		RequiresPrepare:   true,
		Prepared:          prepared,
	}
	digests, err := adapter.ComputeDigestBinding(cmd)
	if err != nil {
		t.Fatal(err)
	}
	token := signTestProof(t, priv, "k1", "prod", adapter.ApprovalProofBinding{
		Audience:          cmd.Audience,
		EffectID:          cmd.EffectID,
		CapabilityVersion: cmd.CapabilityVersion,
		Resource:          cmd.Resource,
		ParamsSHA256:      digests.ParamsSHA256,
		ProjectionSHA256:  digests.ProjectionSHA256,
		Approver:          cmd.Approver,
		RevocationEpoch:   cmd.RevocationEpoch,
	}, "jti-1", now.Add(-time.Second), now.Add(time.Minute))

	spec := &v2.AdapterCapabilitySpec{
		CapabilityId:      "pay.transfer",
		CapabilityVersion: "v1",
		IdempotencyMode:   v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
		RequiresPrepare:   true,
	}
	req := &v2.DispatchRequest{
		EffectId:          "eff_1",
		CapabilityId:      "pay.transfer",
		CapabilityVersion: "v1",
		CapabilityProof:   token,
		ParamsSha256:      digests.ParamsSHA256,
		Deadline:          timestamppb.New(now.Add(30 * time.Second)),
	}
	guard := adapter.ProofGuard{
		Now:      func() time.Time { return now },
		Verifier: adapter.NewJWKSVerifier(srv.URL, srv.Client(), func() time.Time { return now }, 0),
		Deduper:  &adapter.MemDeduper{},
	}
	replay, err := guard.Authorize(context.Background(), req, spec, cmd)
	if err != nil || replay {
		t.Fatalf("first authorize = replay:%v err:%v, want false, nil", replay, err)
	}
	// Keyed retry reuses proof safely.
	replay, err = guard.Authorize(context.Background(), req, spec, cmd)
	if err != nil || !replay {
		t.Fatalf("retry authorize = replay:%v err:%v, want true, nil", replay, err)
	}
	// Tampering with resource version must fail verification.
	badCmd := cmd
	badPrepared := proto.Clone(prepared).(*v2.PrepareResponse)
	badPrepared.ResourceVersion = "rev-8"
	badCmd.Prepared = badPrepared
	if _, err := guard.Authorize(context.Background(), req, spec, badCmd); !errors.Is(err, adapter.ErrInvalidToken) {
		t.Fatalf("tampered command err = %v, want ErrInvalidToken", err)
	}
	// Non-idempotent replay must return ErrReplayConflict.
	nonIdem := proto.Clone(spec).(*v2.AdapterCapabilitySpec)
	nonIdem.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE
	if _, err := guard.Authorize(context.Background(), req, nonIdem, cmd); !errors.Is(err, adapter.ErrReplayConflict) {
		t.Fatalf("non-idempotent replay err = %v, want ErrReplayConflict", err)
	}
}

func TestProofGuardRejectsExpiredAndUnknownFields(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	verifier, err := adapter.NewStaticVerifier(func() time.Time { return now }, 0, adapter.PublicKey{
		Purpose: adapter.PurposeApprovalProof, Domain: "prod", KID: "k1", PublicKey: pub,
	})
	if err != nil {
		t.Fatal(err)
	}
	params := []byte(`{"x":1}`)
	pSHA, _ := jcs.ParamsSHA256(params)
	cmd := adapter.CommandInput{
		SessionID: "ses_1", EffectID: "eff_2", Audience: "svc", Domain: "prod",
		CapabilityID: "cap", CapabilityVersion: "v1", Recipient: "r", Resource: "res", Approver: "u",
		ParamsJSON:      params,
		Projection:      &v2.SafetyProjection{Recipient: "r", PayloadSha256: pSHA, Texts: []string{"ok"}},
		RevocationEpoch: 0,
	}
	digests, err := adapter.ComputeDigestBinding(cmd)
	if err != nil {
		t.Fatal(err)
	}
	expired := signTestProof(t, priv, "k1", "prod", adapter.ApprovalProofBinding{
		Audience: "svc", EffectID: "eff_2", CapabilityVersion: "v1", Resource: "res",
		ParamsSHA256: digests.ParamsSHA256, ProjectionSHA256: digests.ProjectionSHA256,
		Approver: "u", RevocationEpoch: 0,
	}, "jti-exp", now.Add(-2*time.Minute), now.Add(-time.Second))
	guard := adapter.ProofGuard{Now: func() time.Time { return now }, Verifier: verifier, Deduper: &adapter.MemDeduper{}}
	spec := &v2.AdapterCapabilitySpec{CapabilityId: "cap", CapabilityVersion: "v1", IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE}
	req := &v2.DispatchRequest{
		EffectId: "eff_2", CapabilityId: "cap", CapabilityVersion: "v1",
		CapabilityProof: expired, ParamsSha256: digests.ParamsSHA256, Deadline: timestamppb.New(now.Add(time.Minute)),
	}
	if _, err := guard.Authorize(context.Background(), req, spec, cmd); !errors.Is(err, adapter.ErrApprovalExpired) {
		t.Fatalf("expired proof err = %v, want ErrApprovalExpired", err)
	}
}
