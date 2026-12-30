// Package server provides the public, embeddable assembly layer for Yanshi.
//
// Open-source builds (cmd/yanshi) and private company-cloud builds share this
// package: callers construct a Registry, register built-in and custom strategy
// providers and Profiles, and delegate execution to server.Main or AppBuilder.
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
	spimodel "github.com/ruipengliu/yanshi/spi/model"
	spinotify "github.com/ruipengliu/yanshi/spi/notify"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spirealtime "github.com/ruipengliu/yanshi/spi/realtime"
	spisandbox "github.com/ruipengliu/yanshi/spi/sandbox"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
	spispeech "github.com/ruipengliu/yanshi/spi/speech"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// Domain identifies a pluggable strategy domain in Registry.
type Domain string

const (
	DomainStorage      Domain = "storage"
	DomainEventBus     Domain = "eventbus"
	DomainLiveBus      Domain = "livebus"
	DomainBlob         Domain = "blob"
	DomainSandbox      Domain = "sandbox"
	DomainAuth         Domain = "auth"
	DomainKMS          Domain = "kms"
	DomainSecrets      Domain = "secrets"
	DomainModeration   Domain = "moderation"
	DomainDisclosure   Domain = "disclosure"
	DomainRelay        Domain = "relay"
	DomainRateLimit    Domain = "ratelimit"
	DomainAdmission    Domain = "admission"
	DomainModel        Domain = "model"
	DomainSpeech       Domain = "speech"
	DomainRealtime     Domain = "realtime"
	DomainNotifyPusher Domain = "notify.pusher"
	DomainNotifyWaker  Domain = "notify.waker"
	DomainLogging      Domain = "observability.logging"
	DomainTracing      Domain = "observability.tracing"
	DomainMetrics      Domain = "observability.metrics"
)

// StrategyMeta describes a registered strategy provider's semantic
// capabilities and implementation-level preflight validation.
type StrategyMeta struct {
	Name         string
	Capabilities func(raw spi.RawConfig) (spi.Capabilities, error)
	Validate     func(raw spi.RawConfig, prod spi.ProductionMode) error
}

// Profile defines a named deployment preset (such as local, selfhost, or
// company-cloud) combining default YAML v2 settings with optional
// environment-specific fail-closed validation.
type Profile struct {
	Name        string
	Description string
	Defaults    Config
	Validate    func(cfg *Config, caps ResolvedCapabilities) error
}

// HTTPExtensionFactory constructs optional HTTP routes mounted on the gateway
// mux (for example, the built-in dev /console UI or custom company debug/admin
// handlers). Returning (nil, nil) indicates the extension is inactive for cfg.
type HTTPExtensionFactory func(cfg *Config) (map[string]http.Handler, error)

// Registry holds all registered deployment Profiles, dynamic configuration
// sources, and strategy providers for a Yanshi binary.
type Registry struct {
	mu                  sync.RWMutex
	profiles            map[string]Profile
	configSources       map[string]spiconfig.ByteSourceFactory
	strategies          map[Domain]map[string]StrategyMeta
	storageProviders    map[string]storage.Provider
	eventBusFactories   map[string]eventbus.Factory
	liveBusFactories    map[string]livebus.Factory
	blobFactories       map[string]spiblob.Factory
	sandboxFactories    map[string]spisandbox.Factory
	authFactories       map[string]spiauth.Factory
	kmsFactories        map[string]spikms.Factory
	secretsFactories    map[string]spisecrets.Factory
	moderationFactories map[string]spipolicy.ModeratorFactory
	disclosureFactories map[string]spipolicy.DisclosureFactory
	relayFactories      map[string]spipolicy.RelayFactory
	rateLimitFactories  map[string]spiratelimit.Factory
	admissionFactories  map[string]spipolicy.AdmissionFactory
	modelFactories      map[string]spimodel.Factory
	speechFactories     map[string]spispeech.Factory
	realtimeFactories   map[string]spirealtime.Factory
	notifyPusherFactory map[string]spinotify.PusherFactory
	notifyWakerFactory  map[string]spinotify.WakerFactory
	loggingFactories    map[string]spiobs.LogHandlerFactory
	tracingFactories    map[string]spiobs.SpanExporterFactory
	metricsFactories    map[string]spiobs.MetricsExporterFactory
	httpExtensions      map[string]HTTPExtensionFactory
}

// NewRegistry creates an empty Registry ready for built-in and custom registrations.
func NewRegistry() *Registry {
	return &Registry{
		profiles:            make(map[string]Profile),
		configSources:       make(map[string]spiconfig.ByteSourceFactory),
		strategies:          make(map[Domain]map[string]StrategyMeta),
		storageProviders:    make(map[string]storage.Provider),
		eventBusFactories:   make(map[string]eventbus.Factory),
		liveBusFactories:    make(map[string]livebus.Factory),
		blobFactories:       make(map[string]spiblob.Factory),
		sandboxFactories:    make(map[string]spisandbox.Factory),
		authFactories:       make(map[string]spiauth.Factory),
		kmsFactories:        make(map[string]spikms.Factory),
		secretsFactories:    make(map[string]spisecrets.Factory),
		moderationFactories: make(map[string]spipolicy.ModeratorFactory),
		disclosureFactories: make(map[string]spipolicy.DisclosureFactory),
		relayFactories:      make(map[string]spipolicy.RelayFactory),
		rateLimitFactories:  make(map[string]spiratelimit.Factory),
		admissionFactories:  make(map[string]spipolicy.AdmissionFactory),
		modelFactories:      make(map[string]spimodel.Factory),
		speechFactories:     make(map[string]spispeech.Factory),
		realtimeFactories:   make(map[string]spirealtime.Factory),
		notifyPusherFactory: make(map[string]spinotify.PusherFactory),
		notifyWakerFactory:  make(map[string]spinotify.WakerFactory),
		loggingFactories:    make(map[string]spiobs.LogHandlerFactory),
		tracingFactories:    make(map[string]spiobs.SpanExporterFactory),
		metricsFactories:    make(map[string]spiobs.MetricsExporterFactory),
		httpExtensions:      make(map[string]HTTPExtensionFactory),
	}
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

// RegisterConfigSource registers a ByteSourceFactory under name (e.g. "file", "company-cfg").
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

// RegisterStorage registers a storage.Provider and its StrategyMeta under name.
func (r *Registry) RegisterStorage(name string, meta StrategyMeta, provider storage.Provider) error {
	name = strings.TrimSpace(name)
	if name == "" || provider == nil {
		return errors.New("server: storage provider name and implementation are required")
	}
	meta.Name = name
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.storageProviders[name]; exists {
		return fmt.Errorf("server: storage provider %q already registered", name)
	}
	if r.strategies[DomainStorage] == nil {
		r.strategies[DomainStorage] = make(map[string]StrategyMeta)
	}
	r.strategies[DomainStorage][name] = meta
	r.storageProviders[name] = provider
	return nil
}

// MustRegisterStorage registers a storage.Provider or panics on error.
func (r *Registry) MustRegisterStorage(name string, meta StrategyMeta, provider storage.Provider) {
	if err := r.RegisterStorage(name, meta, provider); err != nil {
		panic(err)
	}
}

// StorageProvider looks up a registered storage.Provider by name.
func (r *Registry) StorageProvider(name string) (storage.Provider, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.storageProviders[strings.TrimSpace(name)]
	return p, ok
}

// RegisterEventBus registers an eventbus.Factory and its StrategyMeta under name.
func (r *Registry) RegisterEventBus(name string, meta StrategyMeta, factory eventbus.Factory) error {
	name = strings.TrimSpace(name)
	if name == "" || factory == nil {
		return errors.New("server: eventbus name and factory are required")
	}
	meta.Name = name
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.eventBusFactories[name]; exists {
		return fmt.Errorf("server: eventbus %q already registered", name)
	}
	if r.strategies[DomainEventBus] == nil {
		r.strategies[DomainEventBus] = make(map[string]StrategyMeta)
	}
	r.strategies[DomainEventBus][name] = meta
	r.eventBusFactories[name] = factory
	return nil
}

// MustRegisterEventBus registers an eventbus.Factory or panics on error.
func (r *Registry) MustRegisterEventBus(name string, meta StrategyMeta, factory eventbus.Factory) {
	if err := r.RegisterEventBus(name, meta, factory); err != nil {
		panic(err)
	}
}

// EventBusFactory looks up a registered eventbus.Factory by name.
func (r *Registry) EventBusFactory(name string) (eventbus.Factory, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := r.eventBusFactories[strings.TrimSpace(name)]
	return f, ok
}

// RegisterLiveBus registers a livebus.Factory and its StrategyMeta under name.
func (r *Registry) RegisterLiveBus(name string, meta StrategyMeta, factory livebus.Factory) error {
	name = strings.TrimSpace(name)
	if name == "" || factory == nil {
		return errors.New("server: livebus name and factory are required")
	}
	meta.Name = name
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.liveBusFactories[name]; exists {
		return fmt.Errorf("server: livebus %q already registered", name)
	}
	if r.strategies[DomainLiveBus] == nil {
		r.strategies[DomainLiveBus] = make(map[string]StrategyMeta)
	}
	r.strategies[DomainLiveBus][name] = meta
	r.liveBusFactories[name] = factory
	return nil
}

// MustRegisterLiveBus registers a livebus.Factory or panics on error.
func (r *Registry) MustRegisterLiveBus(name string, meta StrategyMeta, factory livebus.Factory) {
	if err := r.RegisterLiveBus(name, meta, factory); err != nil {
		panic(err)
	}
}

// LiveBusFactory looks up a registered livebus.Factory by name.
func (r *Registry) LiveBusFactory(name string) (livebus.Factory, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := r.liveBusFactories[strings.TrimSpace(name)]
	return f, ok
}
