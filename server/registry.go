// Package server provides the public, embeddable assembly layer for Yanshi.
//
// Callers construct a Registry, register built-in and custom strategy
// providers and optional Profiles, and delegate CLI execution to server.Main
// or NewApp.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	spikms "github.com/ruipengliu/yanshi/spi/kms"
	"github.com/ruipengliu/yanshi/spi/livebus"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// Domain identifies a pluggable strategy domain in Registry.
type Domain string

const (
	DomainStorage   Domain = "storage"
	DomainEventBus  Domain = "eventbus"
	DomainLiveBus   Domain = "livebus"
	DomainBlob      Domain = "blob"
	DomainAuth      Domain = "auth"
	DomainKMS       Domain = "kms"
	DomainSecrets   Domain = "secrets"
	DomainPolicy    Domain = "policy"
	DomainRateLimit Domain = "ratelimit"
	DomainAdmission Domain = "admission"
	DomainLogging   Domain = "observability.logging"
	DomainTracing   Domain = "observability.tracing"
	DomainMetrics   Domain = "observability.metrics"
)

// StrategyMeta describes a registered strategy provider's semantic
// capabilities and implementation-level preflight validation.
type StrategyMeta struct {
	Name         string
	Capabilities func(raw spi.RawConfig) (spi.Capabilities, error)
	Validate     func(raw spi.RawConfig, prod spi.ProductionMode) error
}

// Profile defines a named deployment preset combining default YAML v1 settings
// with optional environment-specific fail-closed validation.
type Profile struct {
	Name        string
	Description string
	Defaults    Config
	Validate    func(cfg *Config, caps ResolvedCapabilities) error
}

// HTTPExtensionFactory constructs optional HTTP routes mounted on the gateway
// mux. Returning (nil, nil) indicates the extension is inactive for cfg.
type HTTPExtensionFactory func(cfg *Config) (map[string]http.Handler, error)

// ModuleContext supplies optional capability modules with resolved config,
// active roles, lifecycle registration, and gateway HTTP route mounting.
type ModuleContext struct {
	Config    *Config
	Roles     map[spi.Role]bool
	Lifecycle *LifecycleManager
	Logger    *slog.Logger
	MountHTTP func(pattern string, handler http.Handler)
}

// CapabilityModule is an optional pluggable runtime module registered in
// Registry (for example, external webhooks, diagnostics, or domain extensions).
type CapabilityModule interface {
	Name() string
	Register(ctx context.Context, env ModuleContext) error
}

// Registry holds all registered deployment Profiles, dynamic configuration
// sources, strategy providers, and optional capability modules for a Yanshi binary.
type Registry struct {
	mu                sync.RWMutex
	profiles          map[string]Profile
	configSources     map[string]spiconfig.ByteSourceFactory
	strategies        map[Domain]map[string]StrategyMeta
	factories         map[Domain]map[string]any
	httpExtensions    map[string]HTTPExtensionFactory
	capabilityModules map[string]CapabilityModule
}

// NewRegistry creates an empty Registry ready for built-in and custom registrations.
func NewRegistry() *Registry {
	return &Registry{
		profiles:          make(map[string]Profile),
		configSources:     make(map[string]spiconfig.ByteSourceFactory),
		strategies:        make(map[Domain]map[string]StrategyMeta),
		factories:         make(map[Domain]map[string]any),
		httpExtensions:    make(map[string]HTTPExtensionFactory),
		capabilityModules: make(map[string]CapabilityModule),
	}
}

func registerStrategy[F any](r *Registry, domain Domain, name string, meta StrategyMeta, factory F, isNil bool) error {
	name = strings.TrimSpace(name)
	if name == "" || isNil {
		return fmt.Errorf("server: %s name and factory are required", domain)
	}
	meta.Name = name
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.factories[domain] == nil {
		r.factories[domain] = make(map[string]any)
	}
	if _, exists := r.factories[domain][name]; exists {
		return fmt.Errorf("server: %s %q already registered", domain, name)
	}
	if r.strategies[domain] == nil {
		r.strategies[domain] = make(map[string]StrategyMeta)
	}
	r.strategies[domain][name] = meta
	r.factories[domain][name] = factory
	return nil
}

func mustRegister(err error) {
	if err != nil {
		panic(err)
	}
}

func lookupStrategy[F any](r *Registry, domain Domain, name string) (F, bool) {
	var zero F
	r.mu.RLock()
	defer r.mu.RUnlock()
	byName := r.factories[domain]
	if byName == nil {
		return zero, false
	}
	raw, ok := byName[strings.TrimSpace(name)]
	if !ok {
		return zero, false
	}
	f, ok := raw.(F)
	return f, ok
}

// RegisterProfile registers a deployment Profile by name.
func (r *Registry) RegisterProfile(p Profile) error {
	name := strings.TrimSpace(p.Name)
	if name == "" {
		return errors.New("server: profile name is required")
	}
	p.Name = name
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.profiles[name]; exists {
		return fmt.Errorf("server: profile %q already registered", name)
	}
	r.profiles[name] = p
	return nil
}

// MustRegisterProfile registers a Profile or panics on invalid/duplicate input.
func (r *Registry) MustRegisterProfile(p Profile) { mustRegister(r.RegisterProfile(p)) }

// Profile looks up a registered Profile by name.
func (r *Registry) Profile(name string) (Profile, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.profiles[strings.TrimSpace(name)]
	return p, ok
}

// ProfileNames returns all registered profile names in sorted order.
func (r *Registry) ProfileNames() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.profiles))
	for name := range r.profiles {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// RegisterConfigSource registers a ByteSourceFactory under name (e.g. "file").
func (r *Registry) RegisterConfigSource(name string, factory spiconfig.ByteSourceFactory) error {
	name = strings.TrimSpace(name)
	if name == "" || factory == nil {
		return errors.New("server: config source name and factory are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.configSources[name]; exists {
		return fmt.Errorf("server: config source %q already registered", name)
	}
	r.configSources[name] = factory
	return nil
}

// MustRegisterConfigSource registers a ByteSourceFactory or panics on error.
func (r *Registry) MustRegisterConfigSource(name string, factory spiconfig.ByteSourceFactory) {
	mustRegister(r.RegisterConfigSource(name, factory))
}

// ConfigSource looks up a registered ByteSourceFactory by name.
func (r *Registry) ConfigSource(name string) (spiconfig.ByteSourceFactory, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := r.configSources[strings.TrimSpace(name)]
	return f, ok
}

// RegisterStrategy registers a strategy descriptor for a given Domain.
func (r *Registry) RegisterStrategy(domain Domain, meta StrategyMeta) error {
	name := strings.TrimSpace(meta.Name)
	if domain == "" || name == "" {
		return errors.New("server: strategy domain and name are required")
	}
	meta.Name = name
	r.mu.Lock()
	defer r.mu.Unlock()
	byName := r.strategies[domain]
	if byName == nil {
		byName = make(map[string]StrategyMeta)
		r.strategies[domain] = byName
	}
	if _, exists := byName[name]; exists {
		return fmt.Errorf("server: strategy %s/%s already registered", domain, name)
	}
	byName[name] = meta
	return nil
}

// MustRegisterStrategy registers a strategy descriptor or panics on error.
func (r *Registry) MustRegisterStrategy(domain Domain, meta StrategyMeta) {
	mustRegister(r.RegisterStrategy(domain, meta))
}

// Strategy looks up a registered strategy descriptor for domain and name.
func (r *Registry) Strategy(domain Domain, name string) (StrategyMeta, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	byName := r.strategies[domain]
	if byName == nil {
		return StrategyMeta{}, false
	}
	m, ok := byName[strings.TrimSpace(name)]
	return m, ok
}

// --- Typed Strategy Domains ---

func (r *Registry) RegisterStorage(name string, meta StrategyMeta, provider storage.Provider) error {
	return registerStrategy(r, DomainStorage, name, meta, provider, provider == nil)
}
func (r *Registry) MustRegisterStorage(name string, meta StrategyMeta, provider storage.Provider) {
	mustRegister(r.RegisterStorage(name, meta, provider))
}
func (r *Registry) StorageProvider(name string) (storage.Provider, bool) {
	return lookupStrategy[storage.Provider](r, DomainStorage, name)
}

func (r *Registry) RegisterEventBus(name string, meta StrategyMeta, factory eventbus.Factory) error {
	return registerStrategy(r, DomainEventBus, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterEventBus(name string, meta StrategyMeta, factory eventbus.Factory) {
	mustRegister(r.RegisterEventBus(name, meta, factory))
}
func (r *Registry) EventBusFactory(name string) (eventbus.Factory, bool) {
	return lookupStrategy[eventbus.Factory](r, DomainEventBus, name)
}

func (r *Registry) RegisterLiveBus(name string, meta StrategyMeta, factory livebus.Factory) error {
	return registerStrategy(r, DomainLiveBus, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterLiveBus(name string, meta StrategyMeta, factory livebus.Factory) {
	mustRegister(r.RegisterLiveBus(name, meta, factory))
}
func (r *Registry) LiveBusFactory(name string) (livebus.Factory, bool) {
	return lookupStrategy[livebus.Factory](r, DomainLiveBus, name)
}

func (r *Registry) RegisterBlob(name string, meta StrategyMeta, factory spiblob.Factory) error {
	return registerStrategy(r, DomainBlob, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterBlob(name string, meta StrategyMeta, factory spiblob.Factory) {
	mustRegister(r.RegisterBlob(name, meta, factory))
}
func (r *Registry) BlobFactory(name string) (spiblob.Factory, bool) {
	return lookupStrategy[spiblob.Factory](r, DomainBlob, name)
}

func (r *Registry) RegisterAuth(name string, meta StrategyMeta, factory spiauth.Factory) error {
	return registerStrategy(r, DomainAuth, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterAuth(name string, meta StrategyMeta, factory spiauth.Factory) {
	mustRegister(r.RegisterAuth(name, meta, factory))
}
func (r *Registry) AuthFactory(name string) (spiauth.Factory, bool) {
	return lookupStrategy[spiauth.Factory](r, DomainAuth, name)
}

func (r *Registry) RegisterKMS(name string, meta StrategyMeta, factory spikms.Factory) error {
	return registerStrategy(r, DomainKMS, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterKMS(name string, meta StrategyMeta, factory spikms.Factory) {
	mustRegister(r.RegisterKMS(name, meta, factory))
}
func (r *Registry) KMSFactory(name string) (spikms.Factory, bool) {
	return lookupStrategy[spikms.Factory](r, DomainKMS, name)
}

func (r *Registry) RegisterSecrets(name string, meta StrategyMeta, factory spisecrets.Factory) error {
	return registerStrategy(r, DomainSecrets, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterSecrets(name string, meta StrategyMeta, factory spisecrets.Factory) {
	mustRegister(r.RegisterSecrets(name, meta, factory))
}
func (r *Registry) SecretsFactory(name string) (spisecrets.Factory, bool) {
	return lookupStrategy[spisecrets.Factory](r, DomainSecrets, name)
}

func (r *Registry) RegisterPolicy(name string, meta StrategyMeta, factory spipolicy.EvaluatorFactory) error {
	return registerStrategy(r, DomainPolicy, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterPolicy(name string, meta StrategyMeta, factory spipolicy.EvaluatorFactory) {
	mustRegister(r.RegisterPolicy(name, meta, factory))
}
func (r *Registry) PolicyFactory(name string) (spipolicy.EvaluatorFactory, bool) {
	return lookupStrategy[spipolicy.EvaluatorFactory](r, DomainPolicy, name)
}

func (r *Registry) RegisterRateLimit(name string, meta StrategyMeta, factory spiratelimit.Factory) error {
	return registerStrategy(r, DomainRateLimit, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterRateLimit(name string, meta StrategyMeta, factory spiratelimit.Factory) {
	mustRegister(r.RegisterRateLimit(name, meta, factory))
}
func (r *Registry) RateLimitFactory(name string) (spiratelimit.Factory, bool) {
	return lookupStrategy[spiratelimit.Factory](r, DomainRateLimit, name)
}

func (r *Registry) RegisterAdmission(name string, meta StrategyMeta, factory spipolicy.AdmissionFactory) error {
	return registerStrategy(r, DomainAdmission, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterAdmission(name string, meta StrategyMeta, factory spipolicy.AdmissionFactory) {
	mustRegister(r.RegisterAdmission(name, meta, factory))
}
func (r *Registry) AdmissionFactory(name string) (spipolicy.AdmissionFactory, bool) {
	return lookupStrategy[spipolicy.AdmissionFactory](r, DomainAdmission, name)
}

func (r *Registry) RegisterLogging(name string, meta StrategyMeta, factory spiobs.LogHandlerFactory) error {
	return registerStrategy(r, DomainLogging, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterLogging(name string, meta StrategyMeta, factory spiobs.LogHandlerFactory) {
	mustRegister(r.RegisterLogging(name, meta, factory))
}
func (r *Registry) LoggingFactory(name string) (spiobs.LogHandlerFactory, bool) {
	return lookupStrategy[spiobs.LogHandlerFactory](r, DomainLogging, name)
}

func (r *Registry) RegisterTracing(name string, meta StrategyMeta, factory spiobs.SpanExporterFactory) error {
	return registerStrategy(r, DomainTracing, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterTracing(name string, meta StrategyMeta, factory spiobs.SpanExporterFactory) {
	mustRegister(r.RegisterTracing(name, meta, factory))
}
func (r *Registry) TracingFactory(name string) (spiobs.SpanExporterFactory, bool) {
	return lookupStrategy[spiobs.SpanExporterFactory](r, DomainTracing, name)
}

func (r *Registry) RegisterMetrics(name string, meta StrategyMeta, factory spiobs.MetricsExporterFactory) error {
	return registerStrategy(r, DomainMetrics, name, meta, factory, factory == nil)
}
func (r *Registry) MustRegisterMetrics(name string, meta StrategyMeta, factory spiobs.MetricsExporterFactory) {
	mustRegister(r.RegisterMetrics(name, meta, factory))
}
func (r *Registry) MetricsFactory(name string) (spiobs.MetricsExporterFactory, bool) {
	return lookupStrategy[spiobs.MetricsExporterFactory](r, DomainMetrics, name)
}

// --- Gateway HTTP Extensions ---

// RegisterHTTPExtension registers an optional HTTP extension plugin mounted on the gateway mux.
func (r *Registry) RegisterHTTPExtension(name string, factory HTTPExtensionFactory) error {
	name = strings.TrimSpace(name)
	if name == "" || factory == nil {
		return fmt.Errorf("server: http extension name and factory are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.httpExtensions[name]; exists {
		return fmt.Errorf("server: http extension %q already registered", name)
	}
	r.httpExtensions[name] = factory
	return nil
}

// MustRegisterHTTPExtension registers an HTTP extension plugin or panics on error.
func (r *Registry) MustRegisterHTTPExtension(name string, factory HTTPExtensionFactory) {
	mustRegister(r.RegisterHTTPExtension(name, factory))
}

// HTTPExtensions builds all active gateway HTTP extension routes for cfg.
func (r *Registry) HTTPExtensions(cfg *Config) (map[string]http.Handler, error) {
	if r == nil {
		return nil, nil
	}
	r.mu.RLock()
	names := make([]string, 0, len(r.httpExtensions))
	for name := range r.httpExtensions {
		names = append(names, name)
	}
	factories := make(map[string]HTTPExtensionFactory, len(r.httpExtensions))
	for k, v := range r.httpExtensions {
		factories[k] = v
	}
	r.mu.RUnlock()
	if len(names) == 0 {
		return nil, nil
	}
	slices.Sort(names)
	out := make(map[string]http.Handler)
	for _, name := range names {
		routes, err := factories[name](cfg)
		if err != nil {
			return nil, fmt.Errorf("http extension %q: %w", name, err)
		}
		for pattern, h := range routes {
			if h != nil {
				out[pattern] = h
			}
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// --- Optional Capability Modules ---

// RegisterCapabilityModule registers an optional pluggable runtime module.
func (r *Registry) RegisterCapabilityModule(mod CapabilityModule) error {
	if mod == nil {
		return errors.New("server: capability module must be non-nil")
	}
	name := strings.TrimSpace(mod.Name())
	if name == "" {
		return errors.New("server: capability module name is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.capabilityModules[name]; exists {
		return fmt.Errorf("server: capability module %q already registered", name)
	}
	r.capabilityModules[name] = mod
	return nil
}

// MustRegisterCapabilityModule registers a CapabilityModule or panics on error.
func (r *Registry) MustRegisterCapabilityModule(mod CapabilityModule) {
	mustRegister(r.RegisterCapabilityModule(mod))
}

// CapabilityModules returns all registered optional capability modules sorted by name.
func (r *Registry) CapabilityModules() []CapabilityModule {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	names := make([]string, 0, len(r.capabilityModules))
	for name := range r.capabilityModules {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]CapabilityModule, 0, len(names))
	for _, name := range names {
		out = append(out, r.capabilityModules[name])
	}
	r.mu.RUnlock()
	return out
}
