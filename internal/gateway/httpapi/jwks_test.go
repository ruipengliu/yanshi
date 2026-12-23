package httpapi_test

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
)

func TestKernelJWKSEndpoint(t *testing.T) {
	const path = "/.well-known/yanshi-jwks.json"
	// 没有任何已登记的身份公钥，JWKS 仍须能匿名获取。
	identity, err := auth.NewJWT("yanshi", nil)
	if err != nil {
		t.Fatal(err)
	}
	api := httpapi.Server{Auth: identity}
	request := func(h http.Handler, method, path string, want int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		if w.Code != want {
			t.Fatalf("%s %s = %d %s, want %d", method, path, w.Code, w.Body, want)
		}
		return w
	}
	request(api.Handler(), http.MethodGet, path, http.StatusNotFound)

	ring, err := auth.NewKernelKeyring(nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := ring.GenerateKey(auth.PurposeApprovalProof, "unit-a", "approval"); err != nil {
		t.Fatal(err)
	}
	api.KernelJWKS = ring.JWKSHandler()
	h := api.Handler()
	if slices.Contains(api.Routes(), "GET "+path) {
		t.Fatal("JWKS is registered in the authenticated routes")
	}
	request(h, http.MethodGet, "/v2/sessions", http.StatusUnauthorized)
	request(h, http.MethodPost, path, http.StatusMethodNotAllowed)
	w := request(h, http.MethodGet, path, http.StatusOK)
	if w.Header().Get("Content-Type") != "application/jwk-set+json" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("JWKS headers = %v", w.Header())
	}
	var set struct {
		Keys []map[string]string `json:"keys"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &set); err != nil || len(set.Keys) != 1 {
		t.Fatalf("JWKS = %s, %v", w.Body, err)
	}
	key := set.Keys[0]
	for k, want := range map[string]string{
		"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "approval",
		"yanshi_purpose": "approval_proof", "yanshi_domain": "unit-a",
	} {
		if key[k] != want {
			t.Fatalf("JWK[%q] = %q, want %q", k, key[k], want)
		}
	}
	if pub, err := base64.RawURLEncoding.DecodeString(key["x"]); err != nil || len(pub) != ed25519.PublicKeySize || len(key) != 8 {
		t.Fatalf("JWK public key or field count invalid: %v, %v", key, err)
	}
	if err := ring.RetireKey(auth.PurposeApprovalProof, "unit-a", "approval"); err != nil {
		t.Fatal(err)
	}
	w = request(h, http.MethodGet, path, http.StatusOK)
	if w.Body.String() != "{\"keys\":[]}\n" {
		t.Fatalf("JWKS after retirement = %s", w.Body)
	}
}
