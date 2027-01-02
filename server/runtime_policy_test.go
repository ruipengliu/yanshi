package server

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
)

type staticTestSecrets struct{}

func (staticTestSecrets) Resolve(context.Context, string) ([]byte, error) {
	return nil, spisecrets.ErrNotFound
}

func (staticTestSecrets) SessionKeySecret(context.Context) ([]byte, error) {
	return []byte("01234567890123456789012345678901"), nil
}

func (staticTestSecrets) OutboxKeys(context.Context) (spisecrets.OutboxKeyRing, error) {
	return spisecrets.OutboxKeyRing{}, nil
}

type typedNilPolicyEvaluator struct{}

func (*typedNilPolicyEvaluator) Evaluate(_ context.Context, _ spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	return base, nil
}

type closableSPIAuth struct {
	staticSPIAuth
	closed *atomic.Bool
}

func (a closableSPIAuth) Close(context.Context) error {
	a.closed.Store(true)
	return nil
}

func TestBuildPolicyEvaluatorRejectsNilFactoryResult(t *testing.T) {
	reg := NewRegistry()
	Policy.MustRegister(reg, "nil-direct", StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, _ spipolicy.BuildOptions) (spipolicy.Evaluator, error) {
		return nil, nil
	})
	Policy.MustRegister(reg, "nil-typed", StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, _ spipolicy.BuildOptions) (spipolicy.Evaluator, error) {
		var p *typedNilPolicyEvaluator
		return p, nil
	})

	for _, name := range []string{"nil-direct", "nil-typed"} {
		t.Run(name, func(t *testing.T) {
			ev, err := buildPolicyEvaluator(t.Context(), reg, StrategySpec{Provider: name}, nil, spi.ProductionMode(false), nil, nil, nil)
			if err == nil || ev != nil {
				t.Fatalf("buildPolicyEvaluator(%s) = (%v, %v), want error", name, ev, err)
			}
			if !strings.Contains(err.Error(), "returned nil evaluator") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}

	// 显式 none 与空 provider 保持合法返回 nil。
	for _, name := range []string{"", "none"} {
		ev, err := buildPolicyEvaluator(t.Context(), reg, StrategySpec{Provider: name}, nil, spi.ProductionMode(false), nil, nil, nil)
		if err != nil || ev != nil {
			t.Fatalf("buildPolicyEvaluator(%q) = (%v, %v), want (nil, nil)", name, ev, err)
		}
	}
}

func TestPrepareRuntimeCleansUpClosersWhenPolicyBuildFails(t *testing.T) {
	reg := NewRegistry()
	var authClosed atomic.Bool
	Auth.MustRegister(reg, "custom-auth", StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Authenticated: true}, nil
		},
	}, func(_ context.Context, _ spi.RawConfig, _ spiauth.BuildOptions) (spiauth.Result, error) {
		return spiauth.Result{
			Authenticator: closableSPIAuth{
				staticSPIAuth: staticSPIAuth{p: spiauth.Principal{
					Tenant: spi.TenantContext{BusinessLine: "bl", EndUser: "u1"},
				}},
				closed: &authClosed,
			},
		}, nil
	})
	Secrets.MustRegister(reg, "test-secrets", StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, _ spisecrets.BuildOptions) (spisecrets.SecretStore, error) {
		return staticTestSecrets{}, nil
	})
	Policy.MustRegister(reg, "broken-nil-policy", StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, _ spipolicy.BuildOptions) (spipolicy.Evaluator, error) {
		return nil, nil
	})

	cfg := Config{
		Version: SchemaVersion,
		Roles:   []string{string(spi.RoleGateway)},
		Runtime: RuntimeConfig{Addr: "127.0.0.1:0"},
		Strategies: StrategiesConfig{
			Secrets: StrategySpec{Provider: "test-secrets"},
			Auth:    StrategySpec{Provider: "custom-auth"},
			Policy:  StrategySpec{Provider: "broken-nil-policy"},
		},
	}
	roles := map[spi.Role]bool{spi.RoleGateway: true}
	caps := ResolvedCapabilities{ByDomain: map[Domain]spi.Capabilities{
		DomainAuth: {Authenticated: true},
	}}

	_, err := prepareRuntime(t.Context(), reg, &cfg, roles, caps, &catalogSources{}, nil)
	if err == nil {
		t.Fatal("prepareRuntime should fail when explicit policy factory returns nil")
	}
	if !authClosed.Load() {
		t.Fatal("prepareRuntime must close already-opened resources when policy build fails")
	}
}
