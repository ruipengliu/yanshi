// Package server provides the public, embeddable assembly layer for Yanshi.
//
// Open-source builds (cmd/yanshi) and private company-cloud builds share this
// package: callers construct a Registry, register built-in and custom strategy
// providers and Profiles, and delegate execution to server.Main or AppBuilder.
package server

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/ruipengliu/yanshi/spi"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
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

// Registry holds all registered deployment Profiles, dynamic configuration
// sources, and strategy providers for a Yanshi binary.
type Registry struct {
	mu            sync.RWMutex
	profiles      map[string]Profile
	configSources map[string]spiconfig.ByteSourceFactory
	strategies    map[Domain]map[string]StrategyMeta
}

// NewRegistry creates an empty Registry ready for built-in and custom registrations.
func NewRegistry() *Registry {
	return &Registry{
		profiles:      make(map[string]Profile),
		configSources: make(map[string]spiconfig.ByteSourceFactory),
		strategies:    make(map[Domain]map[string]StrategyMeta),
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
