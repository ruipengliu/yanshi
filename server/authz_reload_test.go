package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type barrierVerifier struct {
	inner     *dynamicAuthz
	verified  chan struct{}
	release   chan struct{}
	armedOnce bool
}

func (b *barrierVerifier) Verify(ctx context.Context, token string) (auth.Principal, error) {
	p, err := b.inner.Verify(ctx, token)
	if err == nil && b.armedOnce {
		b.armedOnce = false
		close(b.verified)
		<-b.release
	}
	return p, err
}

func (b *barrierVerifier) IsAuthzCurrent(p auth.Principal) bool {
	return b.inner.IsAuthzCurrent(p)
}

func genEd25519TestKey(t *testing.T) (ed25519.PrivateKey, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return priv, string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
}

func signTestUserJWT(t *testing.T, priv ed25519.PrivateKey, kid, bl, user string, now time.Time) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
		"iss": bl,
		"aud": "yanshi",
		"sub": user,
		"iat": now.Unix(),
		"exp": now.Add(30 * time.Minute).Unix(),
	})
	tok.Header["kid"] = kid
	s, err := tok.SignedString(priv)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestDynamicAuthzBlocksCrossVersionKeyAndRouteInterleaving(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	priv1, pub1 := genEd25519TestKey(t)
	priv2, pub2 := genEd25519TestKey(t)
	privOther, pubOther := genEd25519TestKey(t)

	// V1: blA 信任 key1，仅允许 sessions.read（禁止 sessions.input）；blB 保持不变。
	linesV1 := []auth.BusinessLine{
		{
			Name: "blA",
			Keys: []auth.Key{{KID: "k1", Alg: "EdDSA", PublicKey: pub1}},
			ClientRoutes: auth.ClientRouteSettings{
				Allow: []string{auth.RouteSessionsRead},
			},
		},
		{
			Name: "blB",
			Keys: []auth.Key{{KID: "kb", Alg: "EdDSA", PublicKey: pubOther}},
		},
	}
	jwtV1, err := auth.NewJWT("yanshi", clk, linesV1...)
	if err != nil {
		t.Fatal(err)
	}
	caV1, err := auth.NewClientAccess(linesV1)
	if err != nil {
		t.Fatal(err)
	}
	authz := newDynamicAuthz(jwtV1, node.TokenAuth{Verifier: jwtV1}, caV1, false, true, linesV1)

	var notified map[string]bool
	authz.OnReload(func(changed map[string]bool) {
		notified = changed
	})

	// V2: 同时撤销 blA 的 key1（换为 key2）并放开 sessions.input；blB 完全未变更。
	linesV2 := []auth.BusinessLine{
		{
			Name: "blA",
			Keys: []auth.Key{{KID: "k2", Alg: "EdDSA", PublicKey: pub2}},
			ClientRoutes: auth.ClientRouteSettings{
				Allow: []string{auth.RouteSessionsRead, auth.RouteSessionsInput},
			},
		},
		linesV1[1],
	}
	jwtV2, err := auth.NewJWT("yanshi", clk, linesV2...)
	if err != nil {
		t.Fatal(err)
	}
	caV2, err := auth.NewClientAccess(linesV2)
	if err != nil {
		t.Fatal(err)
	}

	tokOldA := signTestUserJWT(t, priv1, "k1", "blA", "u1", clk.Now())
	tokNewA := signTestUserJWT(t, priv2, "k2", "blA", "u1", clk.Now())
	tokB := signTestUserJWT(t, privOther, "kb", "blB", "u2", clk.Now())

	// 屏障模拟：请求在 V1 完成 Verify 后暂停，在进入路由授权前热更新切到 V2。
	pOldA, err := authz.Verify(t.Context(), tokOldA)
	if err != nil {
		t.Fatalf("V1 Verify(tokOldA): %v", err)
	}
	pB, err := authz.Verify(t.Context(), tokB)
	if err != nil {
		t.Fatalf("V1 Verify(tokB): %v", err)
	}

	// 通过真实 HTTP 同步屏障复现交错：请求在 V1 通过 Verify 后暂停，期间热更新撤销 key1 并放开 sessions.input，
	// 随后释放屏障进入 enforceClientAccess，必须返回 401（两个版本都拒绝的请求在交错窗口也绝不放行）。
	bv := &barrierVerifier{
		inner:     authz,
		verified:  make(chan struct{}),
		release:   make(chan struct{}),
		armedOnce: true,
	}
	srv := &httpapi.Server{Auth: bv, ClientAccess: authz}
	handler := srv.Handler()
	reqCh := make(chan int, 1)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/v1/sessions/ses_1/inputs", nil)
		req.Header.Set("Authorization", "Bearer "+tokOldA)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		reqCh <- w.Code
	}()
	<-bv.verified

	// 原子发布 V2。
	authz.Publish(jwtV2, node.TokenAuth{Verifier: jwtV2}, caV2, linesV2)
	close(bv.release)

	if code := <-reqCh; code != http.StatusUnauthorized {
		t.Fatalf("interleaved V1-verified + V2-authorized request got HTTP %d, want 401", code)
	}

	if !notified["blA"] || notified["blB"] {
		t.Fatalf("reload notification = %v, want only blA changed", notified)
	}

	// 旧密钥在 V1 认证后，切到 V2 即使 V2 放开了 RouteSessionsInput，也必须被拒绝（两个版本都拒绝该请求）。
	if authz.IsAuthzCurrent(pOldA) {
		t.Fatal("stale principal from V1 must not remain current after blA reload")
	}
	if authz.AllowsRoute(pOldA, auth.RouteSessionsInput) {
		t.Fatal("stale principal from V1 must be rejected for newly-opened route in V2")
	}

	// 未变更的 blB 仍保持有效，不被无关重载误伤。
	if !authz.IsAuthzCurrent(pB) || !authz.AllowsRoute(pB, auth.RouteSessionsInput) {
		t.Fatal("unchanged business line blB should remain valid across blA reload")
	}

	// V2 新密钥验证后正常允许新放开的路由。
	pNewA, err := authz.Verify(t.Context(), tokNewA)
	if err != nil {
		t.Fatalf("V2 Verify(tokNewA): %v", err)
	}
	if !authz.IsAuthzCurrent(pNewA) || !authz.AllowsRoute(pNewA, auth.RouteSessionsInput) {
		t.Fatal("new V2 principal should be allowed on RouteSessionsInput")
	}
}
