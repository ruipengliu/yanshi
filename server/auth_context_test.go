package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
)

type recordingAuthenticator struct{ seen context.Context }

func (a *recordingAuthenticator) Verify(ctx context.Context, _ string) (spiauth.Principal, error) {
	a.seen = ctx
	return spiauth.Principal{}, ctx.Err()
}

func TestSPIAuthenticatorReceivesCanceledRequest(t *testing.T) {
	type traceKey struct{}
	ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), traceKey{}, "test"), time.Minute)
	cancel()
	deadline, _ := ctx.Deadline()
	for _, path := range []string{"http", "node"} {
		t.Run(path, func(t *testing.T) {
			recorder := &recordingAuthenticator{}
			v, ca, _, err := auth.FromSPI(spiauth.Result{Authenticator: recorder}, spi.ProductionMode(false))
			if err != nil {
				t.Fatal(err)
			}
			_ = ca
			n := node.AuthenticatorFromSPI(nil, v)
			authz := newDynamicAuthz(v, n, nil, true, false, nil)
			switch path {
			case "http":
				handler := auth.Middleware(authz, http.NotFoundHandler())
				r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/sessions", nil)
				r.Header.Set("Authorization", "Bearer test")
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, r)
				if w.Code != http.StatusUnauthorized {
					t.Fatalf("status = %d", w.Code)
				}
			case "node":
				if _, err := authz.Authenticate(ctx, &v1.Hello{Token: "test"}); !errors.Is(err, auth.ErrUnauthenticated) {
					t.Fatalf("Authenticate = %v", err)
				}
			}
			seen := recorder.seen
			if seen == nil || !errors.Is(seen.Err(), context.Canceled) || seen.Value(traceKey{}) != "test" {
				t.Fatal("request cancellation or trace value lost")
			}
			if got, ok := seen.Deadline(); !ok || !got.Equal(deadline) {
				t.Fatal("request deadline lost")
			}
		})
	}
}

type staticSPIAuth struct {
	p spiauth.Principal
}

func (a staticSPIAuth) Verify(_ context.Context, _ string) (spiauth.Principal, error) {
	return a.p, nil
}

func (a staticSPIAuth) VerifyNode(_ context.Context, _ string) (spiauth.Principal, error) {
	return a.p, nil
}

type capturingDirectory struct {
	lastSessionCreate spiauth.Principal
	lastRoute         spiauth.Principal
	lastRouteGroup    string
	allow             bool
}

func (d *capturingDirectory) Lookup(bl string) (spiauth.TenantPolicy, bool) {
	return spiauth.TenantPolicy{BusinessLine: bl, IdentityDomain: "dom-" + bl, Known: true}, true
}

func (d *capturingDirectory) AllowsSessionCreation(p spiauth.Principal) bool {
	d.lastSessionCreate = p
	return d.allow
}

func (d *capturingDirectory) AllowsRoute(p spiauth.Principal, group string) bool {
	d.lastRoute = p
	d.lastRouteGroup = group
	return d.allow
}

func TestSPIAuthRejectsIncompleteOrContradictoryIdentity(t *testing.T) {
	// 保持结构体可比较性（不得包含非可比较字段）。
	var p1, p2 auth.Principal
	var n1, n2 node.Identity
	if p1 != p2 || n1 != n2 {
		t.Fatal("zero identities should be comparable and equal")
	}
	if p1.Service() || p1.Allows("b", "u1") || p1.Allows("", "") {
		t.Fatal("zero Principal must not act as service or allow access")
	}

	cases := []struct {
		name string
		prod spi.ProductionMode
		in   spiauth.Principal
	}{
		{
			name: "missing_end_user_for_non_service",
			prod: false,
			in:   spiauth.Principal{Tenant: spi.TenantContext{BusinessLine: "b"}, IsService: false},
		},
		{
			name: "missing_business_line_for_service",
			prod: false,
			in:   spiauth.Principal{IsService: true},
		},
		{
			name: "missing_business_line_for_user",
			prod: false,
			in:   spiauth.Principal{Tenant: spi.TenantContext{EndUser: "u1"}},
		},
		{
			name: "contradictory_service_with_end_user",
			prod: false,
			in:   spiauth.Principal{Tenant: spi.TenantContext{BusinessLine: "b", EndUser: "u1"}, IsService: true},
		},
		{
			name: "production_unrestricted_rejected",
			prod: true,
			in:   spiauth.Principal{Unrestricted: true},
		},
		{
			name: "dev_unrestricted_contradictory_service",
			prod: false,
			in:   spiauth.Principal{Unrestricted: true, IsService: true},
		},
		{
			name: "dev_unrestricted_contradictory_tenant",
			prod: false,
			in:   spiauth.Principal{Unrestricted: true, Tenant: spi.TenantContext{BusinessLine: "b"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := spiauth.Result{
				Authenticator:     staticSPIAuth{p: tc.in},
				NodeAuthenticator: staticSPIAuth{p: tc.in},
			}
			v, _, _, err := auth.FromSPI(res, tc.prod)
			if err != nil {
				t.Fatal(err)
			}
			na := node.AuthenticatorFromSPI(res.NodeAuthenticator, v)
			if _, err := v.Verify(t.Context(), "tok"); !errors.Is(err, auth.ErrUnauthenticated) {
				t.Fatalf("Verify(%s) err = %v, want ErrUnauthenticated", tc.name, err)
			}
			if _, err := na.Authenticate(t.Context(), &v1.Hello{Token: "tok", BusinessLine: "b", EndUser: "u1"}); !errors.Is(err, auth.ErrUnauthenticated) {
				t.Fatalf("NodeAuth(%s) err = %v, want ErrUnauthenticated", tc.name, err)
			}
		})
	}
}

func TestSPIAuthPreservesVerifiedClaimsAcrossHTTPAndNode(t *testing.T) {
	dir := &capturingDirectory{allow: true}
	userSPI := spiauth.Principal{
		Tenant:   spi.TenantContext{BusinessLine: "bl-1", EndUser: "u-1", IdentityDomain: "corp.example"},
		Subject:  "sub-123",
		ClientID: "cli-abc",
		Scopes:   []string{"sessions:read", "sessions:write"},
	}
	res := spiauth.Result{
		Authenticator:     staticSPIAuth{p: userSPI},
		NodeAuthenticator: staticSPIAuth{p: userSPI},
		Directory:         dir,
	}
	v, ca, _, err := auth.FromSPI(res, spi.ProductionMode(true))
	if err != nil {
		t.Fatal(err)
	}
	na := node.AuthenticatorFromSPI(res.NodeAuthenticator, v)

	kp, err := v.Verify(t.Context(), "tok")
	if err != nil {
		t.Fatalf("Verify user: %v", err)
	}
	if kp.Service() || !kp.Allows("bl-1", "u-1") || kp.Allows("bl-1", "u-2") || kp.Allows("bl-2", "u-1") {
		t.Fatalf("unexpected user authorization semantics: %+v", kp)
	}
	if !ca.AllowsSessionCreation(kp) || !ca.AllowsRoute(kp, auth.RouteSessionsInput) {
		t.Fatal("directory should allow configured user")
	}
	for _, got := range []spiauth.Principal{dir.lastSessionCreate, dir.lastRoute} {
		if got.Subject != "sub-123" || got.ClientID != "cli-abc" ||
			got.Tenant.IdentityDomain != "corp.example" ||
			!reflect.DeepEqual(got.Scopes, []string{"sessions:read", "sessions:write"}) {
			t.Fatalf("directory received mutated/dropped claims: %+v", got)
		}
	}

	// Node 认证同样透传外部声明，且拒绝篡改。
	nid, err := na.Authenticate(t.Context(), &v1.Hello{Token: "tok", BusinessLine: "bl-1", EndUser: "u-1"})
	if err != nil {
		t.Fatalf("NodeAuth user: %v", err)
	}
	if nid.Claims.Subject() != "sub-123" || nid.Claims.ClientID() != "cli-abc" ||
		nid.Claims.IdentityDomain() != "corp.example" ||
		!reflect.DeepEqual(nid.Claims.Scopes(), []string{"sessions:read", "sessions:write"}) {
		t.Fatalf("node identity dropped verified claims: %+v", nid.Claims)
	}

	// 合法服务身份仍允许跨同业务线用户，但不得跨业务线或接入 Node。
	svcSPI := spiauth.Principal{
		Tenant:    spi.TenantContext{BusinessLine: "bl-1"},
		Subject:   "svc-worker",
		IsService: true,
	}
	sv, _, _, err := auth.FromSPI(spiauth.Result{Authenticator: staticSPIAuth{p: svcSPI}}, spi.ProductionMode(true))
	if err != nil {
		t.Fatal(err)
	}
	sna := node.AuthenticatorFromSPI(nil, sv)
	sp, err := sv.Verify(t.Context(), "svc-tok")
	if err != nil {
		t.Fatalf("Verify service: %v", err)
	}
	if !sp.Service() || !sp.Allows("bl-1", "any-user") || sp.Allows("bl-2", "any-user") || sp.Subject() != "svc-worker" {
		t.Fatalf("unexpected service principal: %+v", sp)
	}
	if _, err := sna.Authenticate(t.Context(), &v1.Hello{Token: "svc-tok"}); err == nil {
		t.Fatal("service token must be rejected by node auth")
	}
}

func TestUnauthenticatedDevModeUsesInsecureDevNodeAuth(t *testing.T) {
	reg := NewRegistry()
	Auth.MustRegister(reg, "dev-none", StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Authenticated: false}, nil
		},
	}, func(context.Context, spi.RawConfig, spiauth.BuildOptions) (spiauth.Result, error) {
		return spiauth.Result{
			Authenticator: staticSPIAuth{p: spiauth.Principal{Unrestricted: true}},
		}, nil
	})
	cfg := &Config{
		Version: SchemaVersion,
		Runtime: RuntimeConfig{Addr: "127.0.0.1:8080"},
		Strategies: StrategiesConfig{
			Auth: StrategySpec{Provider: "dev-none"},
		},
	}
	mgr := &LifecycleManager{}
	authz, _, _, _, err := prepareAuthStrategy(t.Context(), reg, cfg, spi.ProductionMode(false), false, nil, nil, nil, mgr, nil, false)
	if err != nil {
		t.Fatalf("prepareAuthStrategy dev: %v", err)
	}
	id, err := authz.Authenticate(t.Context(), &v1.Hello{
		BusinessLine: "dev",
		EndUser:      "u-ws",
		NodeId:       "node-1",
	})
	if err != nil {
		t.Fatalf("dev WebSocket Hello Authenticate failed: %v", err)
	}
	if id.BusinessLine != "dev" || id.EndUser != "u-ws" {
		t.Fatalf("unexpected dev node identity: %+v", id)
	}

	// Production mode must never fall back to InsecureDevAuth.
	prodAuthz, _, _, _, err := prepareAuthStrategy(t.Context(), reg, cfg, spi.ProductionMode(true), false, nil, nil, nil, mgr, nil, false)
	if err != nil {
		t.Fatalf("prepareAuthStrategy prod: %v", err)
	}
	if _, err := prodAuthz.Authenticate(t.Context(), &v1.Hello{
		BusinessLine: "dev",
		EndUser:      "u-ws",
		NodeId:       "node-1",
	}); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("production unauthenticated Hello err = %v, want ErrUnauthenticated", err)
	}
}
