package auth

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestOIDCHTTPSIssuerDecoupling(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	pemText := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := clock.NewFake(now)
	oidcIssuer := "https://accounts.example.com/tenants/demo"

	verifier, err := NewJWT("yanshi", clk, BusinessLine{
		Name:   "demo",
		Issuer: oidcIssuer,
		Keys:   []Key{{KID: "oidc-k1", Alg: "EdDSA", PublicKey: pemText}},
	})
	if err != nil {
		t.Fatalf("NewJWT with HTTPS OIDC issuer: %v", err)
	}
	sign := func(iss string) string {
		tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims{
			Scope: ScopeUser,
			RegisteredClaims: jwt.RegisteredClaims{
				Issuer:    iss,
				Subject:   "user-123",
				Audience:  jwt.ClaimStrings{"yanshi"},
				IssuedAt:  jwt.NewNumericDate(now),
				ExpiresAt: jwt.NewNumericDate(now.Add(10 * time.Minute)),
			},
		})
		tok.Header["kid"] = "oidc-k1"
		signed, err := tok.SignedString(priv)
		if err != nil {
			t.Fatal(err)
		}
		return signed
	}

	p, err := verifier.Verify(t.Context(), sign(oidcIssuer))
	if err != nil {
		t.Fatalf("Verify OIDC HTTPS issuer token: %v", err)
	}
	if p.BusinessLine != "demo" || p.EndUser != "user-123" {
		t.Fatalf("unexpected principal: %+v", p)
	}
	// 配置显式 OIDC Issuer 后，使用旧业务线名作为 iss 必须被拒绝（无隐式回退）。
	if _, err := verifier.Verify(t.Context(), sign("demo")); err == nil {
		t.Fatal("expected token with business line name instead of configured OIDC issuer to fail")
	}

	// 非 HTTPS URL 形式的 issuer 必须在配置阶段被 Fail-Closed 拒绝。
	if _, err := NewJWT("yanshi", clk, BusinessLine{
		Name:   "demo",
		Issuer: "http://insecure.example.com",
		Keys:   []Key{{KID: "oidc-k1", Alg: "EdDSA", PublicKey: pemText}},
	}); err == nil {
		t.Fatal("expected HTTP (non-HTTPS) issuer URL to be rejected")
	}

	// 验证 LoadDir 正确加载并校验 issuer 字段。
	dir := t.TempDir()
	yamlDoc := "name: demo\nissuer: https://accounts.example.com/tenants/demo\n"
	if err := os.WriteFile(filepath.Join(dir, "demo.yaml"), []byte(yamlDoc), 0o600); err != nil {
		t.Fatal(err)
	}
	lines, err := LoadDir(dir)
	if err != nil || len(lines) != 1 || lines[0].Issuer != oidcIssuer {
		t.Fatalf("LoadDir issuer: lines=%+v err=%v", lines, err)
	}

	// 验证远程 JWKS 拉取的公钥同样继承业务线配置的 OIDC Issuer。
	jwksSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]any{{
				"kty": "OKP",
				"crv": "Ed25519",
				"kid": "oidc-k1",
				"alg": "EdDSA",
				"use": "sig",
				"x":   base64.RawURLEncoding.EncodeToString(pub),
			}},
		})
	}))
	defer jwksSrv.Close()
	jwksVerifier, err := NewJWT("yanshi", clk, BusinessLine{
		Name:    "demo",
		Issuer:  oidcIssuer,
		JWKSURL: jwksSrv.URL,
	})
	if err != nil {
		t.Fatalf("NewJWT with JWKS + OIDC issuer: %v", err)
	}
	jwksVerifier.SetJWKSClient(jwksSrv.Client())
	if err := jwksVerifier.RefreshJWKS(t.Context()); err != nil {
		t.Fatalf("RefreshJWKS: %v", err)
	}
	p2, err := jwksVerifier.Verify(t.Context(), sign(oidcIssuer))
	if err != nil || p2.BusinessLine != "demo" {
		t.Fatalf("JWKS OIDC issuer verify failed: p=%+v err=%v", p2, err)
	}
}
