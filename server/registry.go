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
	"reflect"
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

// StrategyKind binds a strategy Domain to its compile-time factory type F for
// generic Register, MustRegister, and Lookup operations on Registry.
type StrategyKind[F any] struct {
	Domain Domain
}

// Exported strategy kind tokens covering all pluggable L0 strategy domains.
var (
	Storage   = StrategyKind[storage.Provider]{Domain: DomainStorage}
	EventBus  = StrategyKind[eventbus.Factory]{Domain: DomainEventBus}
	LiveBus   = StrategyKind[livebus.Factory]{Domain: DomainLiveBus}
	Blob      = StrategyKind[spiblob.Factory]{Domain: DomainBlob}
	Auth      = StrategyKind[spiauth.Factory]{Domain: DomainAuth}
	KMS       = StrategyKind[spikms.Factory]{Domain: DomainKMS}
	Secrets   = StrategyKind[spisecrets.Factory]{Domain: DomainSecrets}
	Policy    = StrategyKind[spipolicy.EvaluatorFactory]{Domain: DomainPolicy}
	RateLimit = StrategyKind[spiratelimit.Factory]{Domain: DomainRateLimit}
	Admission = StrategyKind[spipolicy.AdmissionFactory]{Domain: DomainAdmission}
	Logging   = StrategyKind[spiobs.LogHandlerFactory]{Domain: DomainLogging}
	Tracing   = StrategyKind[spiobs.SpanExporterFactory]{Domain: DomainTracing}
	Metrics   = StrategyKind[spiobs.MetricsExporterFactory]{Domain: DomainMetrics}
)

// StrategyMeta describes a registered strategy provider's semantic
// capabilities, optional default companion buses (for DomainStorage), and
// implementation-level preflight validation.
type StrategyMeta struct {
	Name            string
	Capabilities    func(raw spi.RawConfig) (spi.Capabilities, error)
	Validate        func(raw spi.RawConfig, prod spi.ProductionMode) error
	DefaultEventBus string
	DefaultLiveBus  string
}

// Profile defines a named deployment preset combining default YAML v1 settings
// with optional environment-specific fail-closed validation.
type Profile struct {
	Name        string
	Description string
	Defaults    Config
	Validate    func(cfg *Config, caps ResolvedCapabilities) error
}

// ModuleContext supplies optional capability modules with resolved config,
// production mode, active roles, core stores, blob/secret stores, lifecycle
// registration, structured logging, and gateway HTTP route mounting.
type ModuleContext struct {
	Config     *Config
	Production spi.ProductionMode
	Roles      map[spi.Role]bool
	Stores     storage.CoreStores
	Blobs      spiblob.Store
	Secrets    spisecrets.SecretStore
	Lifecycle  *LifecycleManager
	Logger     *slog.Logger
	MountHTTP  func(pattern string, handler http.Handler)
}

// CapabilityModule is the sole in-process pluggable runtime extension contract
// registered in Registry (for example, external webhooks, diagnostics, or
// domain extensions).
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
	capabilityModules map[string]CapabilityModule
}

// NewRegistry creates an empty Registry ready for built-in and custom registrations.
func NewRegistry() *Registry {
	return &Registry{
		profiles:          make(map[string]Profile),
		configSources:     make(map[string]spiconfig.ByteSourceFactory),
		strategies:        make(map[Domain]map[string]StrategyMeta),
		factories:         make(map[Domain]map[string]any),
		capabilityModules: make(map[string]CapabilityModule),
	}
}

func isNilFactory(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

func mustRegister(err error) {
	if err != nil {
		panic(err)
	}
}

// Register registers a typed strategy factory and preflight metadata under k and name.
func (k StrategyKind[F]) Register(r *Registry, name string, meta StrategyMeta, factory F) error {
	if r == nil {
		return errors.New("server: registry is required")
	}
	name = strings.TrimSpace(name)
	if k.Domain == "" || name == "" || isNilFactory(factory) {
		return fmt.Errorf("server: %s name and factory are required", k.Domain)
	}
	meta.Name = name
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.factories[k.Domain] == nil {
		r.factories[k.Domain] = make(map[string]any)
	}
	if _, exists := r.factories[k.Domain][name]; exists {
		return fmt.Errorf("server: %s %q already registered", k.Domain, name)
	}
	if r.strategies[k.Domain] == nil {
		r.strategies[k.Domain] = make(map[string]StrategyMeta)
	}
	r.strategies[k.Domain][name] = meta
	r.factories[k.Domain][name] = factory
	return nil
}

// MustRegister registers a typed strategy factory or panics on invalid or duplicate input.
func (k StrategyKind[F]) MustRegister(r *Registry, name string, meta StrategyMeta, factory F) {
	mustRegister(k.Register(r, name, meta, factory))
}

// Lookup retrieves a registered typed strategy factory by k and provider name.
func (k StrategyKind[F]) Lookup(r *Registry, name string) (F, bool) {
	var zero F
	if r == nil {
		return zero, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	byName := r.factories[k.Domain]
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

// Strategy looks up a registered strategy descriptor for domain and name.
func (r *Registry) Strategy(domain Domain, name string) (StrategyMeta, bool) {
	if r == nil {
		return StrategyMeta{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	byName := r.strategies[domain]
	if byName == nil {
		return StrategyMeta{}, false
	}
	m, ok := byName[strings.TrimSpace(name)]
	return m, ok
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
