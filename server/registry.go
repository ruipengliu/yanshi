// Package server provides the public, embeddable assembly layer for Yanshi.
//
// Callers construct a Registry, register built-in and custom strategy
// providers and optional Profiles, and delegate CLI execution to server.Main
// or NewApp.
package server

import (
	"errors"
	"fmt"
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

// Registry holds all registered deployment Profiles, dynamic configuration
// sources, and strategy providers for a Yanshi binary.
type Registry struct {
	mu                 sync.RWMutex
	profiles           map[string]Profile
	configSources      map[string]spiconfig.ByteSourceFactory
	strategies         map[Domain]map[string]StrategyMeta
	storageProviders   map[string]storage.Provider
	eventBusFactories  map[string]eventbus.Factory
	liveBusFactories   map[string]livebus.Factory
	blobFactories      map[string]spiblob.Factory
	authFactories      map[string]spiauth.Factory
	kmsFactories       map[string]spikms.Factory
	secretsFactories   map[string]spisecrets.Factory
	policyFactories    map[string]spipolicy.EvaluatorFactory
	rateLimitFactories map[string]spiratelimit.Factory
	admissionFactories map[string]spipolicy.AdmissionFactory
	loggingFactories   map[string]spiobs.LogHandlerFactory
	tracingFactories   map[string]spiobs.SpanExporterFactory
	metricsFactories   map[string]spiobs.MetricsExporterFactory
	httpExtensions     map[string]HTTPExtensionFactory
}

// NewRegistry creates an empty Registry ready for built-in and custom registrations.
func NewRegistry() *Registry {
	return &Registry{
		profiles:           make(map[string]Profile),
		configSources:      make(map[string]spiconfig.ByteSourceFactory),
		strategies:         make(map[Domain]map[string]StrategyMeta),
		storageProviders:   make(map[string]storage.Provider),
		eventBusFactories:  make(map[string]eventbus.Factory),
		liveBusFactories:   make(map[string]livebus.Factory),
		blobFactories:      make(map[string]spiblob.Factory),
		authFactories:      make(map[string]spiauth.Factory),
		kmsFactories:       make(map[string]spikms.Factory),
		secretsFactories:   make(map[string]spisecrets.Factory),
		policyFactories:    make(map[string]spipolicy.EvaluatorFactory),
		rateLimitFactories: make(map[string]spiratelimit.Factory),
		admissionFactories: make(map[string]spipolicy.AdmissionFactory),
		loggingFactories:   make(map[string]spiobs.LogHandlerFactory),
		tracingFactories:   make(map[string]spiobs.SpanExporterFactory),
		metricsFactories:   make(map[string]spiobs.MetricsExporterFactory),
		httpExtensions:     make(map[string]HTTPExtensionFactory),
	}
}

func registerFactory[F any](r *Registry, domain Domain, m map[string]F, name string, meta StrategyMeta, factory F, isNil bool) error {
	name = strings.TrimSpace(name)
	if name == "" || isNil {
		return fmt.Errorf("server: %s name and factory are required", domain)
	}
	meta.Name = name
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := m[name]; exists {
		return fmt.Errorf("server: %s %q already registered", domain, name)
	}
	if r.strategies[domain] == nil {
		r.strategies[domain] = make(map[string]StrategyMeta)
	}
	r.strategies[domain][name] = meta
	m[name] = factory
	return nil
}

func lookupFactory[F any](r *Registry, m map[string]F, name string) (F, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := m[strings.TrimSpace(name)]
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
func (r *Registry) MustRegisterProfile(p Profile) {
	if err := r.RegisterProfile(p); err != nil {
		panic(err)
	}
}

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
	if err := r.RegisterConfigSource(name, factory); err != nil {
		panic(err)
	}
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
	if err := r.RegisterStrategy(domain, meta); err != nil {
		panic(err)
	}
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

// --- Storage ---

func (r *Registry) RegisterStorage(name string, meta StrategyMeta, provider storage.Provider) error {
	return registerFactory(r, DomainStorage, r.storageProviders, name, meta, provider, provider == nil)
}

func (r *Registry) MustRegisterStorage(name string, meta StrategyMeta, provider storage.Provider) {
	if err := r.RegisterStorage(name, meta, provider); err != nil {
		panic(err)
	}
}

func (r *Registry) StorageProvider(name string) (storage.Provider, bool) {
	return lookupFactory(r, r.storageProviders, name)
}

// --- EventBus ---

func (r *Registry) RegisterEventBus(name string, meta StrategyMeta, factory eventbus.Factory) error {
	return registerFactory(r, DomainEventBus, r.eventBusFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterEventBus(name string, meta StrategyMeta, factory eventbus.Factory) {
	if err := r.RegisterEventBus(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) EventBusFactory(name string) (eventbus.Factory, bool) {
	return lookupFactory(r, r.eventBusFactories, name)
}

// --- LiveBus ---

func (r *Registry) RegisterLiveBus(name string, meta StrategyMeta, factory livebus.Factory) error {
	return registerFactory(r, DomainLiveBus, r.liveBusFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterLiveBus(name string, meta StrategyMeta, factory livebus.Factory) {
	if err := r.RegisterLiveBus(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) LiveBusFactory(name string) (livebus.Factory, bool) {
	return lookupFactory(r, r.liveBusFactories, name)
}

// --- Blob ---

func (r *Registry) RegisterBlob(name string, meta StrategyMeta, factory spiblob.Factory) error {
	return registerFactory(r, DomainBlob, r.blobFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterBlob(name string, meta StrategyMeta, factory spiblob.Factory) {
	if err := r.RegisterBlob(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) BlobFactory(name string) (spiblob.Factory, bool) {
	return lookupFactory(r, r.blobFactories, name)
}

// --- Auth ---

func (r *Registry) RegisterAuth(name string, meta StrategyMeta, factory spiauth.Factory) error {
	return registerFactory(r, DomainAuth, r.authFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterAuth(name string, meta StrategyMeta, factory spiauth.Factory) {
	if err := r.RegisterAuth(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) AuthFactory(name string) (spiauth.Factory, bool) {
	return lookupFactory(r, r.authFactories, name)
}

// --- KMS ---

func (r *Registry) RegisterKMS(name string, meta StrategyMeta, factory spikms.Factory) error {
	return registerFactory(r, DomainKMS, r.kmsFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterKMS(name string, meta StrategyMeta, factory spikms.Factory) {
	if err := r.RegisterKMS(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) KMSFactory(name string) (spikms.Factory, bool) {
	return lookupFactory(r, r.kmsFactories, name)
}

// --- Secrets ---

func (r *Registry) RegisterSecrets(name string, meta StrategyMeta, factory spisecrets.Factory) error {
	return registerFactory(r, DomainSecrets, r.secretsFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterSecrets(name string, meta StrategyMeta, factory spisecrets.Factory) {
	if err := r.RegisterSecrets(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) SecretsFactory(name string) (spisecrets.Factory, bool) {
	return lookupFactory(r, r.secretsFactories, name)
}

// --- Policy (unified fail-closed Evaluator) ---

func (r *Registry) RegisterPolicy(name string, meta StrategyMeta, factory spipolicy.EvaluatorFactory) error {
	return registerFactory(r, DomainPolicy, r.policyFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterPolicy(name string, meta StrategyMeta, factory spipolicy.EvaluatorFactory) {
	if err := r.RegisterPolicy(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) PolicyFactory(name string) (spipolicy.EvaluatorFactory, bool) {
	return lookupFactory(r, r.policyFactories, name)
}

// --- RateLimit ---

func (r *Registry) RegisterRateLimit(name string, meta StrategyMeta, factory spiratelimit.Factory) error {
	return registerFactory(r, DomainRateLimit, r.rateLimitFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterRateLimit(name string, meta StrategyMeta, factory spiratelimit.Factory) {
	if err := r.RegisterRateLimit(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) RateLimitFactory(name string) (spiratelimit.Factory, bool) {
	return lookupFactory(r, r.rateLimitFactories, name)
}

// --- Admission ---

func (r *Registry) RegisterAdmission(name string, meta StrategyMeta, factory spipolicy.AdmissionFactory) error {
	return registerFactory(r, DomainAdmission, r.admissionFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterAdmission(name string, meta StrategyMeta, factory spipolicy.AdmissionFactory) {
	if err := r.RegisterAdmission(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) AdmissionFactory(name string) (spipolicy.AdmissionFactory, bool) {
	return lookupFactory(r, r.admissionFactories, name)
}

// --- Observability (Logging / Tracing / Metrics) ---

func (r *Registry) RegisterLogging(name string, meta StrategyMeta, factory spiobs.LogHandlerFactory) error {
	return registerFactory(r, DomainLogging, r.loggingFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterLogging(name string, meta StrategyMeta, factory spiobs.LogHandlerFactory) {
	if err := r.RegisterLogging(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) LoggingFactory(name string) (spiobs.LogHandlerFactory, bool) {
	return lookupFactory(r, r.loggingFactories, name)
}

func (r *Registry) RegisterTracing(name string, meta StrategyMeta, factory spiobs.SpanExporterFactory) error {
	return registerFactory(r, DomainTracing, r.tracingFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterTracing(name string, meta StrategyMeta, factory spiobs.SpanExporterFactory) {
	if err := r.RegisterTracing(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) TracingFactory(name string) (spiobs.SpanExporterFactory, bool) {
	return lookupFactory(r, r.tracingFactories, name)
}

func (r *Registry) RegisterMetrics(name string, meta StrategyMeta, factory spiobs.MetricsExporterFactory) error {
	return registerFactory(r, DomainMetrics, r.metricsFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterMetrics(name string, meta StrategyMeta, factory spiobs.MetricsExporterFactory) {
	if err := r.RegisterMetrics(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) MetricsFactory(name string) (spiobs.MetricsExporterFactory, bool) {
	return lookupFactory(r, r.metricsFactories, name)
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
	if err := r.RegisterHTTPExtension(name, factory); err != nil {
		panic(err)
	}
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
