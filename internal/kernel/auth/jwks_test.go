package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func encodePKIXPEM(t *testing.T, pub any) string {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
}

func TestJWKSRefreshAndRotation(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	clk := clock.NewFake(now)

	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ecPriv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rsaPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	edPub2, edPriv2, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	var mode atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var keys []jwkEntry
		switch mode.Load() {
		case 0:
			keys = []jwkEntry{
				{
					Kty: "OKP", Crv: "Ed25519", Kid: "ed-1", Alg: "EdDSA", Use: "sig",
					X: base64.RawURLEncoding.EncodeToString(edPub),
				},
				{
					Kty: "EC", Crv: "P-256", Kid: "ec-1", Alg: "ES256", Use: "sig",
					X: base64.RawURLEncoding.EncodeToString(ecPriv.X.Bytes()),
					Y: base64.RawURLEncoding.EncodeToString(ecPriv.Y.Bytes()),
				},
				{
					Kty: "RSA", Kid: "rsa-1", Alg: "RS256", Use: "sig",
					N: base64.RawURLEncoding.EncodeToString(rsaPriv.N.Bytes()),
					E: base64.RawURLEncoding.EncodeToString(big.NewInt(int64(rsaPriv.E)).Bytes()),
				},
			}
		case 1:
			keys = []jwkEntry{
				{
					Kty: "OKP", Crv: "Ed25519", Kid: "ed-2", Alg: "EdDSA", Use: "sig",
					X: base64.RawURLEncoding.EncodeToString(edPub2),
				},
			}
		case 2:
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		case 3:
			keys = []jwkEntry{
				{
					Kty: "OKP", Crv: "Ed25519", Kid: "static-1", Alg: "EdDSA", Use: "sig",
					X: base64.RawURLEncoding.EncodeToString(edPub2),
				},
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": keys})
	}))
	defer srv.Close()

	staticPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewJWT("yanshi", clk, BusinessLine{
		Name:    "bl",
		JWKSURL: srv.URL,
		Keys: []Key{
			{KID: "static-1", Alg: "EdDSA", PublicKey: encodePKIXPEM(t, staticPub)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	v.SetJWKSClient(srv.Client())
	if !v.HasJWKS() {
		t.Fatal("expected HasJWKS() == true")
	}
	if err := v.RefreshJWKS(context.Background()); err != nil {
		t.Fatal(err)
	}

	sign := func(kid string, method jwt.SigningMethod, key any) string {
		t.Helper()
		tok := jwt.NewWithClaims(method, claims{
			Scope: ScopeUser,
			RegisteredClaims: jwt.RegisteredClaims{
				Issuer:    "bl",
				Subject:   "u1",
				Audience:  jwt.ClaimStrings{"yanshi"},
				IssuedAt:  jwt.NewNumericDate(now),
				ExpiresAt: jwt.NewNumericDate(now.Add(10 * time.Minute)),
			},
		})
		tok.Header["kid"] = kid
		s, err := tok.SignedString(key)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	for _, tc := range []struct {
		name   string
		kid    string
		method jwt.SigningMethod
		key    any
	}{
		{"ed25519", "ed-1", jwt.SigningMethodEdDSA, edPriv},
		{"ecdsa", "ec-1", jwt.SigningMethodES256, ecPriv},
		{"rsa", "rsa-1", jwt.SigningMethodRS256, rsaPriv},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := v.Verify(t.Context(), sign(tc.kid, tc.method, tc.key))
			if err != nil {
				t.Fatalf("verify failed: %v", err)
			}
			if p.BusinessLine != "bl" || p.EndUser != "u1" {
				t.Fatalf("unexpected principal: %+v", p)
			}
		})
	}

	// 轮换后旧 kid 立即失效，新 kid 生效。
	mode.Store(1)
	if err := v.RefreshJWKS(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Verify(t.Context(), sign("ed-1", jwt.SigningMethodEdDSA, edPriv)); err == nil {
		t.Fatal("rotated-out key must fail")
	}
	if _, err := v.Verify(t.Context(), sign("ed-2", jwt.SigningMethodEdDSA, edPriv2)); err != nil {
		t.Fatalf("new key failed: %v", err)
	}

	// 上游 HTTP 500 必须失败返回，且不能清空原有有效键。
	mode.Store(2)
	if err := v.RefreshJWKS(context.Background()); err == nil {
		t.Fatal("expected HTTP 500 refresh error")
	}
	if _, err := v.Verify(t.Context(), sign("ed-2", jwt.SigningMethodEdDSA, edPriv2)); err != nil {
		t.Fatalf("existing key should stay intact on failed refresh: %v", err)
	}

	// 与静态 kid 冲突时必须拒绝替换。
	mode.Store(3)
	if err := v.RefreshJWKS(context.Background()); err == nil {
		t.Fatal("expected duplicate kid conflict error")
	}
}

func TestJWKSRejectsInsecureAndInvalidURL(t *testing.T) {
	for _, raw := range []string{
		"http://example.com/jwks.json",
		"https://user:pass@example.com/jwks.json",
		"https://example.com/jwks.json#frag",
		"https://",
	} {
		if _, err := NewJWT("yanshi", clock.Real{}, BusinessLine{Name: "bl", JWKSURL: raw}); err == nil {
			t.Errorf("expected rejection for jwks_url %q", raw)
		}
	}
}
