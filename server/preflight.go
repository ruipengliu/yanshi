package server

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/ruipengliu/yanshi/spi"
)

// ResolvedCapabilities aggregates semantic capabilities reported by every
// configured strategy provider for kernel-level fail-closed preflight checks.
type ResolvedCapabilities struct {
	ByDomain map[Domain]spi.Capabilities
}

// For returns the resolved semantic capabilities of a domain.
func (r ResolvedCapabilities) For(d Domain) spi.Capabilities {
	if r.ByDomain == nil {
		return spi.Capabilities{}
	}
	return r.ByDomain[d]
}

// Preflight runs fail-closed startup verification before any external storage
// connection or network listener is opened:
//  1. Structural config and role-boundary checks.
//  2. Per-strategy lookup, capability resolution, and provider self-validation.
//  3. Cross-component capability compatibility (RequiresStorage vs BackendKind).
//  4. Kernel semantic capability invariants (production mode, provider-agnostic).
//  5. Profile-specific additional compliance checks.
func Preflight(cfg *Config, reg *Registry) (ResolvedCapabilities, error) {
	if cfg == nil || reg == nil {
		return ResolvedCapabilities{}, errors.New("server: config and registry are required")
	}
	if cfg.Version != SchemaVersion {
		return ResolvedCapabilities{}, fmt.Errorf("unsupported config version %d (expected %d)", cfg.Version, SchemaVersion)
	}
	roles, err := ParseRoleSet(cfg.Roles)
	if err != nil {
		return ResolvedCapabilities{}, err
	}
	prod := spi.ProductionMode(cfg.IsProduction())

	if err := validateRuntimeStructure(cfg, roles, prod); err != nil {
		return ResolvedCapabilities{}, err
	}

	effective := *cfg
	applyDefaultBuses(&effective, reg)

	caps := ResolvedCapabilities{ByDomain: make(map[Domain]spi.Capabilities)}
	domainSpecs := []struct {
		domain Domain
		spec   StrategySpec
		req    bool
	}{
		{DomainStorage, effective.Strategies.Storage, true},
		{DomainEventBus, effective.Strategies.EventBus, false},
		{DomainLiveBus, effective.Strategies.LiveBus, false},
		{DomainBlob, effective.Strategies.Blob, true},
		{DomainAuth, effective.Strategies.Auth, true},
		{DomainKMS, effective.Strategies.KMS, false},
		{DomainSecrets, effective.Strategies.Secrets, false},
		{DomainPolicy, effective.Strategies.Policy, false},
		{DomainRateLimit, effective.Strategies.RateLimit, false},
		{DomainAdmission, effective.Strategies.Admission, false},
		{DomainLogging, effective.Strategies.Observability.Logging, false},
		{DomainTracing, effective.Strategies.Observability.Tracing, false},
		{DomainMetrics, effective.Strategies.Observability.Metrics, false},
	}
	for _, item := range domainSpecs {
		name := strings.TrimSpace(item.spec.Provider)
		if name == "" {
			if item.req {
				return ResolvedCapabilities{}, fmt.Errorf("missing strategy provider for domain %q", item.domain)
			}
			continue
		}
		meta, ok := reg.Strategy(item.domain, name)
		if !ok {
			return ResolvedCapabilities{}, fmt.Errorf("unknown strategy provider %q for domain %q", name, item.domain)
		}
		raw := item.spec.Config.AsRawConfig()
		if meta.Validate != nil {
			if err := meta.Validate(raw, prod); err != nil {
				return ResolvedCapabilities{}, fmt.Errorf("strategy %s/%s: %w", item.domain, name, err)
			}
		}
		if meta.Capabilities != nil {
			c, err := meta.Capabilities(raw)
			if err != nil {
				return ResolvedCapabilities{}, fmt.Errorf("strategy %s/%s capabilities: %w", item.domain, name, err)
			}
			caps.ByDomain[item.domain] = c
		}
	}

	// Verify all configured config sources exist in Registry.
	for label, src := range map[string]SourceSpec{
		"targets":         effective.Sources.Targets,
		"businesslines":   effective.Sources.BusinessLines,
		"adapter_catalog": effective.Sources.AdapterCatalog,
	} {
		if src.Provider == "" {
			continue
		}
		if _, ok := reg.ConfigSource(src.Provider); !ok {
			return ResolvedCapabilities{}, fmt.Errorf("unknown config source provider %q for sources.%s", src.Provider, label)
		}
	}

	// Cross-component storage binding verification via neutral Capabilities.
	storageKind := strings.TrimSpace(caps.For(DomainStorage).BackendKind)
	for _, item := range domainSpecs {
		if item.domain == DomainStorage {
			continue
		}
		reqKind := strings.TrimSpace(caps.For(item.domain).RequiresStorage)
		if reqKind != "" && storageKind != reqKind {
			return ResolvedCapabilities{}, fmt.Errorf("strategy %s/%s requires storage backend kind %q (got %q)",
				item.domain, strings.TrimSpace(item.spec.Provider), reqKind, storageKind)
		}
	}

	if err := validateKernelSemanticInvariants(roles, caps, prod); err != nil {
		return ResolvedCapabilities{}, err
	}

	if prof, ok := reg.Profile(effective.Profile); ok && prof.Validate != nil {
		if err := prof.Validate(&effective, caps); err != nil {
			return ResolvedCapabilities{}, fmt.Errorf("profile %q validation failed: %w", prof.Name, err)
		}
	}
	return caps, nil
}

func validateRuntimeStructure(cfg *Config, roles map[spi.Role]bool, prod spi.ProductionMode) error {
	for _, pair := range []struct {
		name string
		raw  string
	}{
		{"runtime.drain_timeout", cfg.Runtime.DrainTimeout},
		{"runtime.lease_ttl", cfg.Runtime.LeaseTTL},
	} {
		if _, err := ParseDuration(pair.raw, 0); err != nil {
			return fmt.Errorf("%s: %w", pair.name, err)
		}
	}

	if cfg.Runtime.Workers.Count != nil && *cfg.Runtime.Workers.Count < 0 {
		return errors.New("runtime.workers.count must be non-negative")
	}
	pool := cfg.Runtime.Workers.Pool
	if pool == "" {
		pool = "mixed"
	}
	switch pool {
	case "mixed", "interactive", "any":
	default:
		return errors.New("unknown runtime.workers.pool (mixed | interactive | any)")
	}
	if roles[spi.RoleWorker] && pool == "mixed" {
		workers := 4
		if cfg.Runtime.Workers.Count != nil {
			workers = *cfg.Runtime.Workers.Count
		}
		inter := workers / 4
		if cfg.Runtime.Workers.Interactive != nil && *cfg.Runtime.Workers.Interactive >= 0 {
			inter = *cfg.Runtime.Workers.Interactive
		}
		if workers > 0 && inter >= workers {
			return fmt.Errorf("runtime.workers.interactive must leave at least one worker for long runs (got %d of %d)", inter, workers)
		}
	}

	for id, ep := range cfg.Strategies.Adapters {
		if strings.TrimSpace(id) == "" || !validEndpointURL(ep.Endpoint, bool(prod)) {
			return fmt.Errorf("invalid strategies.adapters[%q].endpoint (HTTPS required in production)", id)
		}
		if bool(prod) && !HasStaticCredential(ep.Token, "") {
			return fmt.Errorf("production requires strategies.adapters[%q].token", id)
		}
	}

	if bool(prod) && cfg.Runtime.Debug.InsecureRemote != nil && *cfg.Runtime.Debug.InsecureRemote {
		return errors.New("production forbids runtime.debug.insecure_remote")
	}
	return nil
}

// validateKernelSemanticInvariants enforces provider-agnostic fail-closed
// security and durability invariants in production mode.
func validateKernelSemanticInvariants(roles map[spi.Role]bool, caps ResolvedCapabilities, prod spi.ProductionMode) error {
	if !prod {
		return nil
	}
	if !caps.For(DomainStorage).Durable {
		return errors.New("production requires a durable storage strategy")
	}
	if !caps.For(DomainBlob).Durable {
		return errors.New("production requires a durable blob storage strategy")
	}
	if !caps.For(DomainBlob).EncryptedTransit {
		return errors.New("production requires encrypted transit for blob storage")
	}
	if !caps.For(DomainAuth).Authenticated {
		return errors.New("production requires an authenticated auth strategy")
	}
	needsKeys := roles[spi.RoleGateway] || roles[spi.RoleWorker]
	if needsKeys && !caps.For(DomainKMS).ControlledKeys {
		return errors.New("production requires a controlled-keys KMS strategy for gateway or worker roles")
	}
	return nil
}

func validEndpointURL(raw string, httpsOnly bool) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Hostname() != "" && u.User == nil && !strings.ContainsAny(raw, "?#\\") &&
		(u.Scheme == "https" || !httpsOnly && u.Scheme == "http")
}
