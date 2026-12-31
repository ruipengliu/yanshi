package auth

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

const testKernelDomain = "unit-a"

func testKernelKey(t *testing.T) (ed25519.PrivateKey, []byte) {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return priv, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func testKernelRing(t *testing.T, c clock.Clock, ttl time.Duration) *KernelKeyring {
	t.Helper()
	r, err := NewKernelKeyring(c, ttl)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func loadTestKernelKey(t *testing.T, r *KernelKeyring, purpose Purpose, domain, kid string) ed25519.PrivateKey {
	t.Helper()
	priv, data := testKernelKey(t)
	if err := r.LoadPEM(purpose, domain, kid, data); err != nil {
		t.Fatal(err)
	}
	return priv
}

func kernelJWTMap(t *testing.T, token string) (*jwt.Token, jwt.MapClaims) {
	t.Helper()
	claims := make(jwt.MapClaims)
	parsed, _, err := jwt.NewParser().ParseUnverified(token, claims)
	if err != nil {
		t.Fatal(err)
	}
	return parsed, claims
}

func signKernelTestJWT(t *testing.T, method jwt.SigningMethod, key any, kid string, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, claims)
	tok.Header["kid"] = kid
	raw, err := tok.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func kernelDigest(s string) string {
	digest := sha256.Sum256([]byte(s))
	return hex.EncodeToString(digest[:])
}

func TestKernelTokenBindings(t *testing.T) {
	clk := clock.NewFake(t0)
	r := testKernelRing(t, clk, 0)
	stepKey := loadTestKernelKey(t, r, PurposeStepToken, testKernelDomain, "step")
	proofKey := loadTestKernelKey(t, r, PurposeApprovalProof, testKernelDomain, "approval")
	otherKey := loadTestKernelKey(t, r, PurposeStepToken, "unit-b", "other")
	v, err := NewKernelVerifierFromJWKS(clk, 0, r.JWKS())
	if err != nil {
		t.Fatal(err)
	}
	// 代次 0 仍须作为显式字段绑定。
	step := StepTokenBinding{Audience: "model", ExecID: "exec-1", SessionID: "session-1", BusinessLine: "bl", EndUser: "user"}
	proof := ApprovalProofBinding{
		Audience: "adapter", EffectID: "effect-1", CapabilityVersion: "v1", Resource: "resource-1",
		ParamsSHA256: kernelDigest("params"), ProjectionSHA256: kernelDigest("projection"), Approver: "user",
	}
	life := KernelTokenLifetime{JTI: "credential-1", IssuedAt: t0, ExpiresAt: t0.Add(DefaultApprovalProofMaxTTL)}
	stepToken, err := r.SignStepToken(testKernelDomain, step, life)
	if err != nil {
		t.Fatal(err)
	}
	proofToken, err := r.SignApprovalProof(testKernelDomain, proof, life)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		token   string
		key     ed25519.PrivateKey
		kid     string
		other   string
		verify  func(string, string) (KernelTokenLifetime, error)
		changes map[string]any
	}{
		{"step", stepToken, stepKey, "step", proofToken,
			func(raw, domain string) (KernelTokenLifetime, error) { return v.VerifyStepToken(raw, domain, step) },
			map[string]any{"aud": "other", "exec_id": "exec-2", "exec_epoch": 1, "session_id": "session-2", "business_line": "other", "end_user": "other"}},
		{"approval", proofToken, proofKey, "approval", stepToken,
			func(raw, domain string) (KernelTokenLifetime, error) {
				return v.VerifyApprovalProof(raw, domain, proof)
			},
			map[string]any{"aud": "other", "effect_id": "effect-2", "capability_version": "v2", "resource": "resource-2",
				"params_sha256": kernelDigest("other params"), "projection_sha256": kernelDigest("other projection"),
				"approver": "other", "revocation_epoch": 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := tc.verify(tc.token, testKernelDomain); err != nil || got.JTI != life.JTI ||
				!got.IssuedAt.Equal(life.IssuedAt) || !got.ExpiresAt.Equal(life.ExpiresAt) {
				t.Fatalf("verify = %+v, %v", got, err)
			}
			reject := func(t *testing.T, raw, domain string) {
				t.Helper()
				if _, err := tc.verify(raw, domain); !errors.Is(err, ErrInvalidKernelToken) {
					t.Fatalf("verify = %v, want ErrInvalidKernelToken", err)
				}
			}
			reject(t, tc.other, testKernelDomain)
			reject(t, tc.token, "unit-b")
			_, original := kernelJWTMap(t, tc.token)
			reject(t, signKernelTestJWT(t, jwt.SigningMethodEdDSA, tc.key, "unknown", original), testKernelDomain)
			reject(t, signKernelTestJWT(t, jwt.SigningMethodHS256, []byte("other algorithm"), tc.kid, original), testKernelDomain)
			reject(t, signKernelTestJWT(t, jwt.SigningMethodEdDSA, otherKey, "other", original), testKernelDomain)

			tc.changes["purpose"] = "other"
			tc.changes["domain"] = "unit-b"
			for claim, value := range tc.changes {
				t.Run(claim, func(t *testing.T) {
					_, changed := kernelJWTMap(t, tc.token)
					delete(changed, claim)
					reject(t, signKernelTestJWT(t, jwt.SigningMethodEdDSA, tc.key, tc.kid, changed), testKernelDomain)
					// 即使签名有效，变更过的绑定也不能授权当前请求。
					changed[claim] = value
					reject(t, signKernelTestJWT(t, jwt.SigningMethodEdDSA, tc.key, tc.kid, changed), testKernelDomain)
				})
			}
			for _, field := range []string{"jti", "iat", "exp"} {
				t.Run("missing_"+field, func(t *testing.T) {
					_, changed := kernelJWTMap(t, tc.token)
					value := changed[field]
					delete(changed, field)
					reject(t, signKernelTestJWT(t, jwt.SigningMethodEdDSA, tc.key, tc.kid, changed), testKernelDomain)
					changed[strings.ToUpper(field)] = value
					reject(t, signKernelTestJWT(t, jwt.SigningMethodEdDSA, tc.key, tc.kid, changed), testKernelDomain)
				})
			}
			for claim := range original {
				t.Run("tampered_"+claim, func(t *testing.T) {
					_, changed := kernelJWTMap(t, tc.token)
					changed[claim] = "tampered"
					data, err := json.Marshal(changed)
					if err != nil {
						t.Fatal(err)
					}
					parts := strings.Split(tc.token, ".")
					parts[1] = base64.RawURLEncoding.EncodeToString(data)
					reject(t, strings.Join(parts, "."), testKernelDomain)
				})
			}
		})
	}

	// 即使把内核公钥登记成业务线公钥，内核签发的凭据也不满足用户或服务令牌的契约。
	der, err := x509.MarshalPKIXPublicKey(stepKey.Public())
	if err != nil {
		t.Fatal(err)
	}
	identity, err := NewJWT(step.Audience, clk, BusinessLine{Name: step.BusinessLine, Keys: []Key{{
		KID: "step", Alg: "EdDSA", PublicKey: string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := identity.Verify(t.Context(), stepToken); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("business identity accepted a kernel token: %v", err)
	}
}

func TestApprovalProofLifetime(t *testing.T) {
	clk := clock.NewFake(t0)
	r := testKernelRing(t, clk, 0)
	key := loadTestKernelKey(t, r, PurposeApprovalProof, testKernelDomain, "approval")
	b := ApprovalProofBinding{
		Audience: "adapter", EffectID: "effect", CapabilityVersion: "v1", Resource: "resource",
		ParamsSHA256: kernelDigest("p"), ProjectionSHA256: kernelDigest("v"), Approver: "user", RevocationEpoch: 7,
	}
	life := KernelTokenLifetime{JTI: "id", IssuedAt: t0, ExpiresAt: t0.Add(DefaultApprovalProofMaxTTL)}
	raw, err := r.SignApprovalProof(testKernelDomain, b, life)
	if err != nil {
		t.Fatal(err)
	}
	_, valid := kernelJWTMap(t, raw)
	for _, tc := range []struct {
		name string
		life KernelTokenLifetime
	}{
		{"empty_jti", KernelTokenLifetime{"", life.IssuedAt, life.ExpiresAt}},
		{"missing_iat", KernelTokenLifetime{life.JTI, time.Time{}, life.ExpiresAt}},
		{"expired", KernelTokenLifetime{life.JTI, t0.Add(-time.Minute), t0}},
		{"future_iat", KernelTokenLifetime{life.JTI, t0.Add(time.Second), t0.Add(time.Minute)}},
		{"over_limit", KernelTokenLifetime{life.JTI, life.IssuedAt, life.ExpiresAt.Add(time.Nanosecond)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := r.SignApprovalProof(testKernelDomain, b, tc.life); !errors.Is(err, ErrInvalidKernelToken) {
				t.Fatalf("sign = %v, want ErrInvalidKernelToken", err)
			}
		})
	}
	for _, exp := range []any{life.ExpiresAt.Add(time.Second).Unix(), float64(life.ExpiresAt.Unix()) + 0.5} {
		valid["exp"] = exp
		long := signKernelTestJWT(t, jwt.SigningMethodEdDSA, key, "approval", valid)
		if _, err := r.VerifyApprovalProof(long, testKernelDomain, b); !errors.Is(err, ErrInvalidKernelToken) {
			t.Fatalf("verify proof with exp=%v: %v", exp, err)
		}
	}
	strict, err := NewKernelVerifierFromJWKS(clk, time.Minute, r.JWKS())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := strict.VerifyApprovalProof(raw, testKernelDomain, b); !errors.Is(err, ErrInvalidKernelToken) {
		t.Fatalf("verify proof with stricter TTL: %v", err)
	}
	clk.Advance(DefaultApprovalProofMaxTTL)
	if _, err := r.VerifyApprovalProof(raw, testKernelDomain, b); !errors.Is(err, ErrInvalidKernelToken) || !errors.Is(err, ErrApprovalExpired) {
		t.Fatalf("verify expired proof: %v", err)
	}
	b.Resource += "-other"
	if _, err := r.VerifyApprovalProof(raw, testKernelDomain, b); !errors.Is(err, ErrInvalidKernelToken) || errors.Is(err, ErrApprovalExpired) {
		t.Fatalf("wrong resource classified as expiry: %v", err)
	}
}

func TestKernelKeyRotation(t *testing.T) {
	clk := clock.NewFake(t0)
	r := testKernelRing(t, clk, 0)
	priv, data := testKernelKey(t)
	if err := r.LoadPEM(PurposeStepToken, testKernelDomain, "old", data); err != nil {
		t.Fatal(err)
	}
	rejectLoad := func(purpose Purpose, domain, kid string, key []byte) {
		t.Helper()
		if err := r.LoadPEM(purpose, domain, kid, key); err == nil {
			t.Fatalf("accepted key for %s, %s, %s", purpose, domain, kid)
		}
	}
	rejectLoad(PurposeApprovalProof, testKernelDomain, "duplicate", data)
	rejectLoad(PurposeStepToken, "unit-b", "duplicate", data)
	rejectLoad(Purpose("service"), testKernelDomain, "identity", data)
	identity, err := GenerateDevKey("bl", "dev")
	if err != nil {
		t.Fatal(err)
	}
	identityPEM, err := identity.MarshalPEM()
	if err != nil {
		t.Fatal(err)
	}
	rejectLoad(PurposeStepToken, testKernelDomain, "identity", identityPEM)

	step := StepTokenBinding{Audience: "model", ExecID: "exec", ExecEpoch: 2, SessionID: "session", BusinessLine: "bl", EndUser: "user"}
	life := KernelTokenLifetime{JTI: "id", IssuedAt: t0, ExpiresAt: t0.Add(time.Minute)}
	sign := func(want string) string {
		t.Helper()
		raw, err := r.SignStepToken(testKernelDomain, step, life)
		if err != nil {
			t.Fatal(err)
		}
		parsed, _ := kernelJWTMap(t, raw)
		if kid := parsed.Header["kid"]; kid != want {
			t.Fatalf("signing kid = %v, want %s", kid, want)
		}
		return raw
	}
	old := sign("old")
	pub := priv.Public().(ed25519.PublicKey)
	static, err := NewKernelVerifier(clk, 0, KernelPublicKey{
		Purpose: PurposeStepToken, Domain: testKernelDomain, KID: "old", PublicKey: pub,
	})
	if err != nil {
		t.Fatal(err)
	}
	clear(pub)
	if _, err := static.VerifyStepToken(old, testKernelDomain, step); err != nil {
		t.Fatalf("static verifier lost its public key: %v", err)
	}
	if err := r.GenerateKey(PurposeStepToken, testKernelDomain, "new"); err != nil {
		t.Fatal(err)
	}
	sign("old")
	keys := r.JWKS()
	if len(keys.Keys) != 2 || keys.Keys[0].KID != "new" || keys.Keys[1].KID != "old" {
		t.Fatalf("staged JWKS = %+v", keys)
	}
	overlap, err := NewKernelVerifierFromJWKS(clk, 0, keys)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.PromoteKey(PurposeStepToken, testKernelDomain, "new"); err != nil {
		t.Fatal(err)
	}
	active := sign("new")
	for _, raw := range []string{old, active} {
		if _, err := r.VerifyStepToken(raw, testKernelDomain, step); err != nil {
			t.Fatalf("ring rejected token during overlap: %v", err)
		}
		if _, err := overlap.VerifyStepToken(raw, testKernelDomain, step); err != nil {
			t.Fatalf("public verifier rejected token during overlap: %v", err)
		}
	}
	if _, err := static.VerifyStepToken(active, testKernelDomain, step); !errors.Is(err, ErrInvalidKernelToken) {
		t.Fatalf("unrefreshed verifier accepted new key: %v", err)
	}

	if err := r.RetireKey(PurposeStepToken, testKernelDomain, "old"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.VerifyStepToken(old, testKernelDomain, step); !errors.Is(err, ErrInvalidKernelToken) {
		t.Fatalf("ring accepted retired key: %v", err)
	}
	keys = r.JWKS()
	if len(keys.Keys) != 1 || keys.Keys[0].KID != "new" {
		t.Fatalf("JWKS after retirement = %+v", keys)
	}
	refreshed, err := NewKernelVerifierFromJWKS(clk, 0, keys)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := refreshed.VerifyStepToken(old, testKernelDomain, step); !errors.Is(err, ErrInvalidKernelToken) {
		t.Fatalf("refreshed verifier accepted retired key: %v", err)
	}
	if _, err := refreshed.VerifyStepToken(active, testKernelDomain, step); err != nil {
		t.Fatal(err)
	}
	rejectLoad(PurposeApprovalProof, testKernelDomain, "retired", data)
	_, next := testKernelKey(t)
	rejectLoad(PurposeStepToken, testKernelDomain, "old", next)
}

func TestKernelVerifierRejectsInvalidJWKS(t *testing.T) {
	r := testKernelRing(t, nil, 0)
	if err := r.GenerateKey(PurposeStepToken, testKernelDomain, "step"); err != nil {
		t.Fatal(err)
	}
	keys := r.JWKS().Keys
	for name, mutate := range map[string]func(*JWK){
		"kty":     func(k *JWK) { k.Kty = "EC" },
		"crv":     func(k *JWK) { k.Crv = "X25519" },
		"alg":     func(k *JWK) { k.Alg = "HS256" },
		"use":     func(k *JWK) { k.Use = "enc" },
		"kid":     func(k *JWK) { k.KID = "" },
		"x":       func(k *JWK) { k.X += "=" },
		"purpose": func(k *JWK) { k.Purpose = "service" },
		"domain":  func(k *JWK) { k.Domain = "" },
	} {
		t.Run(name, func(t *testing.T) {
			copied := slices.Clone(keys)
			mutate(&copied[0])
			if _, err := NewKernelVerifierFromJWKS(nil, 0, JWKS{Keys: copied}); err == nil {
				t.Fatal("accepted invalid JWK")
			}
		})
	}
	duplicate := keys[0]
	duplicate.KID, duplicate.Purpose = "approval", PurposeApprovalProof
	if _, err := NewKernelVerifierFromJWKS(nil, 0, JWKS{Keys: []JWK{keys[0], duplicate}}); err == nil {
		t.Fatal("accepted public key material reused for approval")
	}
}

func TestStepSignerTracksActiveKey(t *testing.T) {
	r := testKernelRing(t, clock.NewFake(t0), 0)
	priv, _ := testKernelKey(t)
	public, err := x509.MarshalPKIXPublicKey(priv.Public())
	if err != nil {
		t.Fatal(err)
	}
	if err := r.LoadPublicPEM(PurposeStepToken, testKernelDomain, "verify", pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: public})); err != nil {
		t.Fatal(err)
	}
	if err := r.GenerateKey(PurposeStepToken, testKernelDomain, "new"); err != nil {
		t.Fatal(err)
	}
	if r.CanSignStepToken(testKernelDomain) {
		t.Fatal("仅供验签的首把公钥被视为签发者")
	}
	if err := r.PromoteKey(PurposeStepToken, testKernelDomain, "new"); err != nil {
		t.Fatal(err)
	}
	if !r.CanSignStepToken(testKernelDomain) || r.CanSignStepToken("unregistered") {
		t.Fatal("步令牌签发域不正确")
	}
	if err := r.RetireKey(PurposeStepToken, testKernelDomain, "new"); err != nil {
		t.Fatal(err)
	}
	if r.CanSignStepToken(testKernelDomain) {
		t.Fatal("签发者下线后仍视为可签发")
	}
}
