package server

import (
	"errors"
	"fmt"
	"net/url"
	"os"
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

// Preflight runs the two-layer fail-closed startup verification before any
// external storage connection or network listener is opened:
//  1. Structural config and role-boundary checks.
//  2. Per-strategy lookup, capability resolution, and provider self-validation.
//  3. Kernel semantic capability invariants (production mode, provider-agnostic).
//  4. Profile-specific additional compliance checks.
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

	// Standalone A2A adapter skips full kernel storage/blob/sandbox/auth validation.
	standaloneA2A := len(roles) == 1 && roles[spi.RoleAdapter] && strings.TrimSpace(cfg.Strategies.Adapters.A2AConfig) != ""

	caps := ResolvedCapabilities{ByDomain: make(map[Domain]spi.Capabilities)}
	if !standaloneA2A {
		domainSpecs := []struct {
			domain Domain
			spec   StrategySpec
			req    bool
		}{
			{DomainStorage, cfg.Strategies.Storage, true},
			{DomainEventBus, cfg.Strategies.EventBus, false},
			{DomainLiveBus, cfg.Strategies.LiveBus, false},
			{DomainBlob, cfg.Strategies.Blob, true},
			{DomainSandbox, cfg.Strategies.Sandbox, false},
			{DomainAuth, cfg.Strategies.Auth, true},
			{DomainKMS, cfg.Strategies.KMS, false},
			{DomainSecrets, cfg.Strategies.Secrets, false},
			{DomainModeration, cfg.Strategies.Moderation, false},
			{DomainDisclosure, cfg.Strategies.Disclosure, false},
			{DomainRelay, cfg.Strategies.Relay, false},
			{DomainRateLimit, cfg.Strategies.RateLimit, false},
			{DomainAdmission, cfg.Strategies.Admission, false},
			{DomainModel, cfg.Strategies.Model, false},
			{DomainSpeech, cfg.Strategies.Speech, false},
			{DomainRealtime, cfg.Strategies.Realtime, false},
			{DomainNotifyPusher, cfg.Strategies.Notify.Pusher, false},
			{DomainNotifyWaker, cfg.Strategies.Notify.Waker, false},
			{DomainLogging, cfg.Strategies.Observability.Logging, false},
			{DomainTracing, cfg.Strategies.Observability.Tracing, false},
			{DomainMetrics, cfg.Strategies.Observability.Metrics, false},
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
			"targets":         cfg.Sources.Targets,
			"businesslines":   cfg.Sources.BusinessLines,
			"shards":          cfg.Sources.Shards,
			"pricing":         cfg.Sources.Pricing,
			"providers":       cfg.Sources.Providers,
			"adapter_catalog": cfg.Sources.AdapterCatalog,
			"mcp":             cfg.Sources.MCP,
		} {
			if src.Provider == "" {
				continue
			}
			if _, ok := reg.ConfigSource(src.Provider); !ok {
				return ResolvedCapabilities{}, fmt.Errorf("unknown config source provider %q for sources.%s", src.Provider, label)
			}
		}

		if err := validateKernelSemanticInvariants(cfg, roles, caps, prod); err != nil {
			return ResolvedCapabilities{}, err
		}
	}

	if prof, ok := reg.Profile(cfg.Profile); ok && prof.Validate != nil {
		if err := prof.Validate(cfg, caps); err != nil {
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
		{"runtime.usage_retention", cfg.Runtime.UsageRetention},
		{"runtime.call_playback_grace", cfg.Runtime.CallPlaybackGrace},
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

	a := cfg.Strategies.Adapters
	if a.A2AConfig != "" && !roles[spi.RoleAdapter] {
		return errors.New("strategies.adapters.a2a_config requires adapter role")
	}
	if a.A2AAdapterURL != "" {
		if !roles[spi.RoleWorker] {
			return errors.New("strategies.adapters.a2a_adapter_url requires worker role")
		}
		if !validEndpointURL(a.A2AAdapterURL, bool(prod)) {
			return errors.New("invalid strategies.adapters.a2a_adapter_url (HTTPS required in production)")
		}
	}
	if a.AdapterAddr != "" && !roles[spi.RoleAdapter] {
		return errors.New("strategies.adapters.adapter_addr requires adapter role")
	}
	for id, rawURL := range a.Endpoints {
		if strings.TrimSpace(id) == "" || !validEndpointURL(rawURL, bool(prod)) {
			return fmt.Errorf("invalid strategies.adapters.endpoints[%q] (HTTPS required in production)", id)
		}
		if prod && adapterEndpointToken(id) == "" {
			return fmt.Errorf("production requires an adapter token for adapter endpoint %q", id)
		}
	}

	if prod {
		switch {
		case a.A2AConfig != "" && (roles[spi.RoleWorker] || roles[spi.RoleGateway]):
			return errors.New("production forbids strategies.adapters.a2a_config with gateway or worker")
		case a.AdapterURL != "" && !validEndpointURL(a.AdapterURL, true):
			return errors.New("production requires an HTTPS strategies.adapters.adapter_url")
		case a.ExecutionCheckURL != "" && !validEndpointURL(a.ExecutionCheckURL, true):
			return errors.New("production requires an HTTPS strategies.adapters.execution_check_url")
		case cfg.Runtime.Debug.Faults != nil && *cfg.Runtime.Debug.Faults:
			return errors.New("production forbids runtime.debug.faults")
		case cfg.Runtime.Debug.Console != nil && *cfg.Runtime.Debug.Console:
			return errors.New("production forbids runtime.debug.console")
		case cfg.Runtime.Debug.InsecureRemote != nil && *cfg.Runtime.Debug.InsecureRemote:
			return errors.New("production forbids runtime.debug.insecure_remote")
		}
	}
	return nil
}

// validateKernelSemanticInvariants enforces provider-agnostic fail-closed
// security and durability invariants in production mode.
func validateKernelSemanticInvariants(cfg *Config, roles map[spi.Role]bool, caps ResolvedCapabilities, prod spi.ProductionMode) error {
	// Sharding requires a storage strategy that declares sharding support.
	if cfg.Sources.Shards.Provider != "" && !cfg.Sources.Shards.Config.IsZero() && !caps.For(DomainStorage).SupportsSharding {
		return errors.New("sources.shards requires a storage strategy with sharding support")
	}

	// Standalone adapter forbids kernel signing keys regardless of production mode.
	if roles[spi.RoleAdapter] && len(roles) == 1 && caps.For(DomainKMS).ControlledKeys {
		return errors.New("standalone adapter forbids kernel signing keys")
	}

	if !prod {
		return nil
	}

	// Semantic durability invariant (does NOT hardcode "postgres" or "s3").
	if !caps.For(DomainStorage).Durable {
		return errors.New("production requires a durable storage strategy")
	}
	if !caps.For(DomainBlob).Durable {
		return errors.New("production requires a durable blob storage strategy")
	}
	if !caps.For(DomainBlob).EncryptedTransit {
		return errors.New("production requires encrypted transit for blob storage")
	}
	// Semantic authentication invariant (does NOT hardcode "jwt").
	if !caps.For(DomainAuth).Authenticated {
		return errors.New("production requires an authenticated auth strategy")
	}
	// Semantic sandbox isolation invariant (when sandbox is enabled).
	if cfg.Strategies.Sandbox.Provider != "" && cfg.Strategies.Sandbox.Provider != "none" && !caps.For(DomainSandbox).IsolatedSandbox {
		return errors.New("production requires an isolated sandbox strategy")
	}
	// Semantic controlled execution keys invariant for gateway/worker/sandbox.
	needsKeys := roles[spi.RoleGateway] || roles[spi.RoleWorker] || roles[spi.RoleSandbox]
	if needsKeys && !caps.For(DomainKMS).ControlledKeys {
		return errors.New("production requires a controlled-keys KMS strategy for gateway, worker, or sandbox roles")
	}
	// Semantic moderation invariant (unless explicitly allowed by moderation config).
	if !caps.For(DomainModeration).Moderated {
		return errors.New("production requires a real moderation strategy (or explicit allow_unmoderated_production)")
	}
	// Peer transport authentication check on non-loopback peer listeners.
	if cfg.Runtime.PeerAddr != "" && cfg.Runtime.PeerAddr != "off" && !isLoopbackAddr(cfg.Runtime.PeerAddr) {
		if strings.TrimSpace(os.Getenv("YANSHI_PEER_TOKEN")) == "" {
			return errors.New("production requires YANSHI_PEER_TOKEN for non-loopback peer_addr")
		}
	}
	return nil
}

func validEndpointURL(raw string, httpsOnly bool) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Hostname() != "" && u.User == nil && !strings.ContainsAny(raw, "?#\\") &&
		(u.Scheme == "https" || !httpsOnly && u.Scheme == "http")
}

func adapterEndpointToken(adapterID string) string {
	envName := "YANSHI_ADAPTER_TOKEN_" + strings.ToUpper(strings.NewReplacer("-", "_", ".", "_").Replace(adapterID))
	if tok := strings.TrimSpace(os.Getenv(envName)); tok != "" {
		return tok
	}
	return strings.TrimSpace(os.Getenv("YANSHI_ADAPTER_TOKEN"))
}
