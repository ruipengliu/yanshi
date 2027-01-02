package auth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

var t0 = time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)

func setup(t *testing.T) (*JWT, *SigningKey, *SigningKey) {
	t.Helper()
	demo, err := GenerateDevKey("demo", "demo-1")
	if err != nil {
		t.Fatal(err)
	}
	other, err := GenerateDevKey("other", "other-1")
	if err != nil {
		t.Fatal(err)
	}
	var lines []BusinessLine
	for _, k := range []*SigningKey{demo, other} {
		bl, err := k.Public()
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, bl)
	}
	v, err := NewJWT("yanshi", clock.NewFake(t0), lines...)
	if err != nil {
		t.Fatal(err)
	}
	return v, demo, other
}

func TestVerifyUserAndServiceTokens(t *testing.T) {
	v, demo, _ := setup(t)
	tok, _ := demo.Sign("yanshi", "u1", time.Hour, t0)
	p, err := v.Verify(t.Context(), tok)
	if err != nil {
		t.Fatal(err)
	}
	if p.BusinessLine != "demo" || p.EndUser != "u1" || p.Service() || !p.Expires.Equal(t0.Add(time.Hour)) {
		t.Fatalf("principal = %+v", p)
	}
	if !p.Allows("demo", "u1") || p.Allows("demo", "u2") || p.Allows("other", "u1") {
		t.Fatal("user token scope is wrong")
	}

	tok, _ = demo.Sign("yanshi", "", time.Hour, t0)
	p, err = v.Verify(t.Context(), tok)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Service() || !p.Allows("demo", "anyone") || p.Allows("other", "u1") {
		t.Fatalf("service principal = %+v", p)
	}
}

// forge 用 demo 的密钥签发任意声明，用于构造各种不合规令牌。
func forge(t *testing.T, k *SigningKey, kid string, c jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, c)
	tok.Header["kid"] = kid
	s, err := tok.SignedString(k.Key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestRejectsInvalidTokens(t *testing.T) {
	v, demo, other := setup(t)
	valid := func() jwt.MapClaims {
		return jwt.MapClaims{"iss": "demo", "sub": "u1", "aud": "yanshi", "iat": t0.Unix(), "exp": t0.Add(time.Hour).Unix()}
	}
	with := func(k string, val any) jwt.MapClaims {
		c := valid()
		if val == nil {
			delete(c, k)
		} else {
			c[k] = val
		}
		return c
	}
	good := forge(t, demo, "demo-1", valid())
	parts := strings.Split(good, ".")
	noneHeader := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","kid":"demo-1"}`))

	ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	es := jwt.NewWithClaims(jwt.SigningMethodES256, valid())
	es.Header["kid"] = "demo-1"
	esToken, _ := es.SignedString(ecKey)

	cases := map[string]string{
		"empty":                   "",
		"garbage":                 "a.b.c",
		"tampered payload":        parts[0] + "." + base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"demo","sub":"u2","aud":"yanshi"}`)) + "." + parts[2],
		"alg none":                noneHeader + "." + parts[1] + ".",
		"alg differs from key":    esToken,
		"unknown kid":             forge(t, demo, "nope", valid()),
		"signed by other line":    forge(t, other, "demo-1", valid()),
		"issuer does not own key": forge(t, other, "other-1", valid()),
		"wrong audience":          forge(t, demo, "demo-1", with("aud", "staging")),
		"expired":                 forge(t, demo, "demo-1", with("exp", t0.Add(-2*time.Minute).Unix())),
		"missing exp":             forge(t, demo, "demo-1", with("exp", nil)),
		"missing iat":             forge(t, demo, "demo-1", with("iat", nil)),
		"lifetime over max_ttl":   forge(t, demo, "demo-1", with("exp", t0.Add(2*time.Hour).Unix())),
		"user token without sub":  forge(t, demo, "demo-1", with("sub", nil)),
		"service token with sub":  forge(t, demo, "demo-1", with("scope", "service")),
		"unknown scope":           forge(t, demo, "demo-1", with("scope", "admin")),
	}
	for name, tok := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := v.Verify(t.Context(), tok); !errors.Is(err, ErrUnauthenticated) {
				t.Fatalf("err = %v, want ErrUnauthenticated", err)
			}
		})
	}
	// 时钟偏差在 Leeway 内可接受。
	if _, err := v.Verify(t.Context(), forge(t, demo, "demo-1", with("exp", t0.Add(-30*time.Second).Unix()))); err != nil {
		t.Fatalf("token within leeway rejected: %v", err)
	}
}

func TestConfigRejectsMismatchedKeys(t *testing.T) {
	demo, _ := GenerateDevKey("demo", "k1")
	bl, _ := demo.Public()
	bl.Keys[0].Alg = "RS256"
	if _, err := NewJWT("yanshi", clock.Real{}, bl); err == nil {
		t.Fatal("accepted an Ed25519 key declared as RS256")
	}
	bl.Keys[0].Alg = "EdDSA"
	if _, err := NewJWT("yanshi", clock.Real{}, bl, bl); err == nil {
		t.Fatal("accepted duplicate business line")
	}
	bl.MaxTTL = 48 * time.Hour
	if _, err := NewJWT("yanshi", clock.Real{}, bl); err == nil {
		t.Fatal("accepted max_ttl above limit")
	}
	bl.MaxTTL = time.Hour
	bl.IdentityDomain = " corp "
	if _, err := NewJWT("yanshi", clock.Real{}, bl); err == nil {
		t.Fatal("accepted identity_domain with surrounding spaces")
	}
}

func TestLoadDirIdentityDomainValidation(t *testing.T) {
	cases := []struct {
		name  string
		yaml  string
		want  string
		valid bool
	}{
		{name: "omitted", yaml: "name: a\n", want: "", valid: true},
		{name: "empty", yaml: "name: a\nidentity_domain: \"\"\n", want: "", valid: true},
		{name: "simple", yaml: "name: a\nidentity_domain: corp-main\n", want: "corp-main", valid: true},
		{name: "dotted", yaml: "name: a\nidentity_domain: acme.example_1\n", want: "acme.example_1", valid: true},
		{name: "spaces only", yaml: "name: a\nidentity_domain: \"   \"\n", valid: false},
		{name: "leading space", yaml: "name: a\nidentity_domain: \" corp\"\n", valid: false},
		{name: "trailing space", yaml: "name: a\nidentity_domain: \"corp \"\n", valid: false},
		{name: "inner space", yaml: "name: a\nidentity_domain: \"corp main\"\n", valid: false},
		{name: "tab", yaml: "name: a\nidentity_domain: \"corp\\tmain\"\n", valid: false},
		{name: "newline", yaml: "name: a\nidentity_domain: \"corp\\nmain\"\n", valid: false},
		{name: "control char", yaml: "name: a\nidentity_domain: \"corp\\x00\"\n", valid: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "a.yaml"), []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			lines, err := LoadDir(dir)
			if (err == nil) != tc.valid {
				t.Fatalf("LoadDir err = %v, want valid=%v", err, tc.valid)
			}
			if tc.valid && (len(lines) != 1 || lines[0].IdentityDomain != tc.want) {
				t.Fatalf("loaded = %+v, want domain %q", lines, tc.want)
			}
		})
	}
}

func TestSigningKeyRoundTrip(t *testing.T) {
	k, _ := GenerateDevKey("demo", "demo-1")
	b, err := k.MarshalPEM()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "demo.key")
	if err := writeFile(path, b); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadSigningKey(path)
	if err != nil {
		t.Fatal(err)
	}
	bl, _ := k.Public()
	v, _ := NewJWT("yanshi", clock.Real{}, bl)
	tok, _ := loaded.Sign("yanshi", "u1", time.Minute, time.Now())
	if p, err := v.Verify(t.Context(), tok); err != nil || p.EndUser != "u1" {
		t.Fatalf("p = %+v, err = %v", p, err)
	}
}

func writeFile(path string, b []byte) error { return os.WriteFile(path, b, 0o600) }

func TestMiddlewareUnauthorizedJSON(t *testing.T) {
	v, _, _ := setup(t)
	h := Middleware(v, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	cases := []struct {
		name        string
		authHeader  string
		wantWWWAuth string
		wantError   string
	}{
		{
			name:        "missing bearer token",
			authHeader:  "",
			wantWWWAuth: "Bearer",
			wantError:   "missing bearer token",
		},
		{
			name:        "invalid token",
			authHeader:  "Bearer secret-bad-token-value",
			wantWWWAuth: `Bearer error="invalid_token"`,
			wantError:   "invalid token",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			if got := rec.Header().Get("Content-Type"); got != "application/json" {
				t.Fatalf("Content-Type = %q, want application/json", got)
			}
			if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
				t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
			}
			if got := rec.Header().Get("WWW-Authenticate"); got != tc.wantWWWAuth {
				t.Fatalf("WWW-Authenticate = %q, want %q", got, tc.wantWWWAuth)
			}
			if strings.Contains(rec.Body.String(), "secret-bad-token-value") {
				t.Fatalf("response leaked bearer token: %s", rec.Body.String())
			}
			var resp struct {
				Error string `json:"error"`
				Code  string `json:"code"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode body %q: %v", rec.Body.String(), err)
			}
			if resp.Code != "unauthenticated" || resp.Error != tc.wantError {
				t.Fatalf("body = %+v, want error=%q code=unauthenticated", resp, tc.wantError)
			}
		})
	}
}
