package server

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/spi"
)

// SchemaVersion is the required YAML v2 schema version for Yanshi configs.
const SchemaVersion = 2

// DefaultProfileName is activated when neither -config nor -profile is supplied.
const DefaultProfileName = "local"

// Config is the layered YAML v2 configuration schema.
type Config struct {
	Version    int              `yaml:"version"`
	Profile    string           `yaml:"profile"`
	Production *bool            `yaml:"production"`
	Roles      []string         `yaml:"roles"`
	Runtime    RuntimeConfig    `yaml:"runtime"`
	Sources    SourcesConfig    `yaml:"sources"`
	Strategies StrategiesConfig `yaml:"strategies"`
}

// RuntimeConfig holds process-scoped networking, worker pool, feature toggles, and debug settings.
type RuntimeConfig struct {
	Addr              string         `yaml:"addr"`
	PeerAddr          string         `yaml:"peer_addr"`
	PeerAdvertise     string         `yaml:"peer_advertise"`
	DrainTimeout      string         `yaml:"drain_timeout"`
	LeaseTTL          string         `yaml:"lease_ttl"`
	UsageRetention    string         `yaml:"usage_retention"`
	CallPlaybackGrace string         `yaml:"call_playback_grace"`
	Workers           WorkersConfig  `yaml:"workers"`
	Features          FeaturesConfig `yaml:"features"`
	Debug             DebugConfig    `yaml:"debug"`
}

// FeaturesConfig toggles optional product-layer kernel/gateway capabilities.
// Unset booleans default to enabled for backward compatibility; cloud deployments
// that outsource scheduling or realtime media can set them to false so endpoints
// return HTTP 501 Not Implemented cleanly.
type FeaturesConfig struct {
	Schedules *bool `yaml:"schedules"`
	Realtime  *bool `yaml:"realtime"`
}

// WorkersConfig configures worker concurrency and pool partitioning.
type WorkersConfig struct {
	Count              *int     `yaml:"count"`
	Interactive        *int     `yaml:"interactive"`
	Pool               string   `yaml:"pool"`
	BusinessLines      []string `yaml:"business_lines"`
	SandboxControllers *int     `yaml:"sandbox_controllers"`
}

// DebugConfig holds development-only toggles rejected in production mode.
type DebugConfig struct {
	Console        *bool `yaml:"console"`
	Faults         *bool `yaml:"faults"`
	InsecureRemote *bool `yaml:"insecure_remote"`
	Trace          *bool `yaml:"trace"`
}

// SourceSpec selects a registered spi/config.ByteSource provider and its config.
type SourceSpec struct {
	Provider string  `yaml:"provider"`
	Config   RawYAML `yaml:"config"`
}

// SourcesConfig configures dynamic configuration and catalog sources.
type SourcesConfig struct {
	DefaultProvider string     `yaml:"default_provider"`
	Targets         SourceSpec `yaml:"targets"`
	BusinessLines   SourceSpec `yaml:"businesslines"`
	Shards          SourceSpec `yaml:"shards"`
	Pricing         SourceSpec `yaml:"pricing"`
	Providers       SourceSpec `yaml:"providers"`
	AdapterCatalog  SourceSpec `yaml:"adapter_catalog"`
	MCP             SourceSpec `yaml:"mcp"`
}

// StrategySpec selects a registered strategy provider and passes its opaque config.
type StrategySpec struct {
	Provider string  `yaml:"provider"`
	Config   RawYAML `yaml:"config"`
}

// StrategiesConfig collects all pluggable strategy domains.
type StrategiesConfig struct {
	Storage       StrategySpec        `yaml:"storage"`
	EventBus      StrategySpec        `yaml:"eventbus"`
	LiveBus       StrategySpec        `yaml:"livebus"`
	Blob          StrategySpec        `yaml:"blob"`
	Sandbox       StrategySpec        `yaml:"sandbox"`
	Auth          StrategySpec        `yaml:"auth"`
	KMS           StrategySpec        `yaml:"kms"`
	Secrets       StrategySpec        `yaml:"secrets"`
	Moderation    StrategySpec        `yaml:"moderation"`
	Disclosure    StrategySpec        `yaml:"disclosure"`
	Relay         StrategySpec        `yaml:"relay"`
	RateLimit     StrategySpec        `yaml:"ratelimit"`
	Admission     StrategySpec        `yaml:"admission"`
	Model         StrategySpec        `yaml:"model"`
	Speech        StrategySpec        `yaml:"speech"`
	Realtime      StrategySpec        `yaml:"realtime"`
	Adapters      AdaptersConfig      `yaml:"adapters"`
	Notify        NotifyConfig        `yaml:"notify"`
	Observability ObservabilityConfig `yaml:"observability"`
}

// AdaptersConfig configures external effect adapters, MCP remote proxy, and A2A.
type AdaptersConfig struct {
	Endpoints         map[string]string `yaml:"endpoints"`
	A2AAdapterURL     string            `yaml:"a2a_adapter_url"`
	A2AConfig         string            `yaml:"a2a_config"`
	AdapterAddr       string            `yaml:"adapter_addr"`
	AdapterURL        string            `yaml:"adapter_url"`
	AdapterJWKSFile   string            `yaml:"adapter_jwks_file"`
	AdapterJWKSURL    string            `yaml:"adapter_jwks_url"`
	ExecutionCheckURL string            `yaml:"execution_check_url"`
}

// NotifyConfig configures outbound push and offline device wake strategies.
type NotifyConfig struct {
	Pusher StrategySpec `yaml:"pusher"`
	Waker  StrategySpec `yaml:"waker"`
}

// ObservabilityConfig configures logging, tracing, and metrics strategies.
type ObservabilityConfig struct {
	Logging StrategySpec `yaml:"logging"`
	Tracing StrategySpec `yaml:"tracing"`
	Metrics StrategySpec `yaml:"metrics"`
}

// LoadOptions specifies minimal CLI overrides applied on top of YAML v2 and Profile defaults.
type LoadOptions struct {
	ConfigPath      string
	ProfileOverride string
	RolesOverride   []string
}

// LoadConfig reads an optional YAML v2 config file, merges it with the selected
// Profile defaults, expands top-level ${ENV_VAR} placeholders strictly, and
// applies minimal CLI overrides.
func LoadConfig(opts LoadOptions, reg *Registry) (*Config, error) {
	if reg == nil {
		return nil, errors.New("server: registry is required")
	}
	var raw []byte
	if path := strings.TrimSpace(opts.ConfigPath); path != "" {
		var err error
		raw, err = os.ReadFile(filepath.Clean(path)) //nolint:gosec // G703: operator-supplied CLI config path
		if err != nil {
			return nil, errors.New("cannot read -config file; check its path and permissions")
		}
	}
	return LoadConfigBytes(raw, opts.ProfileOverride, opts.RolesOverride, reg)
}

// LoadConfigBytes parses YAML v2 bytes (or empty bytes for zero-config mode),
// merges Profile defaults, and applies CLI profile/roles overrides.
func LoadConfigBytes(raw []byte, profileOverride string, rolesOverride []string, reg *Registry) (*Config, error) {
	if reg == nil {
		return nil, errors.New("server: registry is required")
	}
	var userCfg Config
	hasDoc := len(bytes.TrimSpace(raw)) > 0
	if hasDoc {
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true)
		if err := dec.Decode(&userCfg); err != nil && !errors.Is(err, io.EOF) {
			return nil, formatSanitizedYAMLError(err)
		}
		var extra any
		if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
			return nil, errors.New("parse -config: unexpected trailing YAML document")
		}
		if userCfg.Version != SchemaVersion {
			return nil, fmt.Errorf("invalid config: unsupported or missing version %d (expected version: %d)", userCfg.Version, SchemaVersion)
		}
		if err := expandConfigStrings(&userCfg); err != nil {
			return nil, err
		}
	}

	profileName := strings.TrimSpace(profileOverride)
	if profileName == "" {
		profileName = strings.TrimSpace(userCfg.Profile)
	}
	if profileName == "" {
		profileName = DefaultProfileName
	}
	prof, ok := reg.Profile(profileName)
	if !ok {
		return nil, fmt.Errorf("unknown profile (registered: %s)", strings.Join(reg.ProfileNames(), ", "))
	}

	merged := MergeConfig(prof.Defaults, userCfg)
	merged.Version = SchemaVersion
	merged.Profile = prof.Name
	if len(rolesOverride) > 0 {
		merged.Roles = slices.Clone(rolesOverride)
	}
	if len(merged.Roles) == 0 {
		merged.Roles = []string{"all"}
	}
	applyDefaultSourceProvider(&merged.Sources)
	return &merged, nil
}

// ParseRoleSet expands role names ("all" expands to every known spi.Role).
func ParseRoleSet(roles []string) (map[spi.Role]bool, error) {
	out := make(map[spi.Role]bool)
	if len(roles) == 0 {
		for _, r := range spi.AllRoles() {
			out[r] = true
		}
		return out, nil
	}
	for _, entry := range roles {
		for _, part := range strings.Split(entry, ",") {
			r := strings.TrimSpace(part)
			if r == "" {
				continue
			}
			if r == "all" {
				for _, all := range spi.AllRoles() {
					out[all] = true
				}
				continue
			}
			role := spi.Role(r)
			if !role.Valid() {
				return nil, errors.New("unknown role (want gateway, worker, sandbox, janitor, adapter, or all)")
			}
			out[role] = true
		}
	}
	if len(out) == 0 {
		return nil, errors.New("roles must contain at least one role")
	}
	return out, nil
}

// IsProduction returns the effective production mode flag.
func (c *Config) IsProduction() bool {
	return c != nil && c.Production != nil && *c.Production
}

// ParseDuration parses a non-negative duration string, returning fallback when empty.
func ParseDuration(raw string, fallback time.Duration) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q", raw)
	}
	if d < 0 {
		return 0, fmt.Errorf("duration must be non-negative")
	}
	return d, nil
}

// MergeConfig overlays non-zero fields of overlay onto base.
func MergeConfig(base, overlay Config) Config {
	out := base
	if overlay.Version != 0 {
		out.Version = overlay.Version
	}
	if overlay.Profile != "" {
		out.Profile = overlay.Profile
	}
	if overlay.Production != nil {
		v := *overlay.Production
		out.Production = &v
	}
	if len(overlay.Roles) > 0 {
		out.Roles = slices.Clone(overlay.Roles)
	}
	out.Runtime = mergeRuntime(base.Runtime, overlay.Runtime)
	out.Sources = mergeSources(base.Sources, overlay.Sources)
	out.Strategies = mergeStrategies(base.Strategies, overlay.Strategies)
	return out
}

func mergeRuntime(base, over RuntimeConfig) RuntimeConfig {
	out := base
	if over.Addr != "" {
		out.Addr = over.Addr
	}
	if over.PeerAddr != "" {
		out.PeerAddr = over.PeerAddr
	}
	if over.PeerAdvertise != "" {
		out.PeerAdvertise = over.PeerAdvertise
	}
	if over.DrainTimeout != "" {
		out.DrainTimeout = over.DrainTimeout
	}
	if over.LeaseTTL != "" {
		out.LeaseTTL = over.LeaseTTL
	}
	if over.UsageRetention != "" {
		out.UsageRetention = over.UsageRetention
	}
	if over.CallPlaybackGrace != "" {
		out.CallPlaybackGrace = over.CallPlaybackGrace
	}
	if over.Workers.Count != nil {
		v := *over.Workers.Count
		out.Workers.Count = &v
	}
	if over.Workers.Interactive != nil {
		v := *over.Workers.Interactive
		out.Workers.Interactive = &v
	}
	if over.Workers.Pool != "" {
		out.Workers.Pool = over.Workers.Pool
	}
	if len(over.Workers.BusinessLines) > 0 {
		out.Workers.BusinessLines = slices.Clone(over.Workers.BusinessLines)
	}
	if over.Workers.SandboxControllers != nil {
		v := *over.Workers.SandboxControllers
		out.Workers.SandboxControllers = &v
	}
	if over.Features.Schedules != nil {
		v := *over.Features.Schedules
		out.Features.Schedules = &v
	}
	if over.Features.Realtime != nil {
		v := *over.Features.Realtime
		out.Features.Realtime = &v
	}
	if over.Debug.Console != nil {
		v := *over.Debug.Console
		out.Debug.Console = &v
	}
	if over.Debug.Faults != nil {
		v := *over.Debug.Faults
		out.Debug.Faults = &v
	}
	if over.Debug.InsecureRemote != nil {
		v := *over.Debug.InsecureRemote
		out.Debug.InsecureRemote = &v
	}
	if over.Debug.Trace != nil {
		v := *over.Debug.Trace
		out.Debug.Trace = &v
	}
	return out
}

// SchedulesEnabled reports whether built-in session schedules are enabled (default true).
func (c *Config) SchedulesEnabled() bool {
	return c == nil || c.Runtime.Features.Schedules == nil || *c.Runtime.Features.Schedules
}

// RealtimeEnabled reports whether realtime duplex calls are enabled (default true unless explicitly disabled).
func (c *Config) RealtimeEnabled() bool {
	return c == nil || c.Runtime.Features.Realtime == nil || *c.Runtime.Features.Realtime
}

func mergeSourceSpec(base, over SourceSpec) SourceSpec {
	out := base
	if over.Provider != "" {
		out.Provider = over.Provider
		// When switching providers without explicit config, drop the old provider's config block.
		if over.Config.IsZero() && over.Provider != base.Provider {
			out.Config = RawYAML{}
		}
	}
	if !over.Config.IsZero() {
		out.Config = over.Config
	}
	return out
}

func mergeSources(base, over SourcesConfig) SourcesConfig {
	out := base
	if over.DefaultProvider != "" {
		out.DefaultProvider = over.DefaultProvider
	}
	out.Targets = mergeSourceSpec(base.Targets, over.Targets)
	out.BusinessLines = mergeSourceSpec(base.BusinessLines, over.BusinessLines)
	out.Shards = mergeSourceSpec(base.Shards, over.Shards)
	out.Pricing = mergeSourceSpec(base.Pricing, over.Pricing)
	out.Providers = mergeSourceSpec(base.Providers, over.Providers)
	out.AdapterCatalog = mergeSourceSpec(base.AdapterCatalog, over.AdapterCatalog)
	out.MCP = mergeSourceSpec(base.MCP, over.MCP)
	return out
}

func mergeStrategySpec(base, over StrategySpec) StrategySpec {
	out := base
	if over.Provider != "" {
		out.Provider = over.Provider
		if over.Config.IsZero() && over.Provider != base.Provider {
			out.Config = RawYAML{}
		}
	}
	if !over.Config.IsZero() {
		out.Config = over.Config
	}
	return out
}

func mergeStrategies(base, over StrategiesConfig) StrategiesConfig {
	out := base
	out.Storage = mergeStrategySpec(base.Storage, over.Storage)
	out.EventBus = mergeStrategySpec(base.EventBus, over.EventBus)
	out.LiveBus = mergeStrategySpec(base.LiveBus, over.LiveBus)
	out.Blob = mergeStrategySpec(base.Blob, over.Blob)
	out.Sandbox = mergeStrategySpec(base.Sandbox, over.Sandbox)
	out.Auth = mergeStrategySpec(base.Auth, over.Auth)
	out.KMS = mergeStrategySpec(base.KMS, over.KMS)
	out.Secrets = mergeStrategySpec(base.Secrets, over.Secrets)
	out.Moderation = mergeStrategySpec(base.Moderation, over.Moderation)
	out.Disclosure = mergeStrategySpec(base.Disclosure, over.Disclosure)
	out.Relay = mergeStrategySpec(base.Relay, over.Relay)
	out.RateLimit = mergeStrategySpec(base.RateLimit, over.RateLimit)
	out.Admission = mergeStrategySpec(base.Admission, over.Admission)
	out.Model = mergeStrategySpec(base.Model, over.Model)
	out.Speech = mergeStrategySpec(base.Speech, over.Speech)
	out.Realtime = mergeStrategySpec(base.Realtime, over.Realtime)
	out.Adapters = mergeAdapters(base.Adapters, over.Adapters)
	out.Notify.Pusher = mergeStrategySpec(base.Notify.Pusher, over.Notify.Pusher)
	out.Notify.Waker = mergeStrategySpec(base.Notify.Waker, over.Notify.Waker)
	out.Observability.Logging = mergeStrategySpec(base.Observability.Logging, over.Observability.Logging)
	out.Observability.Tracing = mergeStrategySpec(base.Observability.Tracing, over.Observability.Tracing)
	out.Observability.Metrics = mergeStrategySpec(base.Observability.Metrics, over.Observability.Metrics)
	return out
}

func mergeAdapters(base, over AdaptersConfig) AdaptersConfig {
	out := base
	if len(over.Endpoints) > 0 {
		out.Endpoints = make(map[string]string, len(over.Endpoints))
		for k, v := range over.Endpoints {
			out.Endpoints[k] = v
		}
	}
	if over.A2AAdapterURL != "" {
		out.A2AAdapterURL = over.A2AAdapterURL
	}
	if over.A2AConfig != "" {
		out.A2AConfig = over.A2AConfig
	}
	if over.AdapterAddr != "" {
		out.AdapterAddr = over.AdapterAddr
	}
	if over.AdapterURL != "" {
		out.AdapterURL = over.AdapterURL
	}
	if over.AdapterJWKSFile != "" {
		out.AdapterJWKSFile = over.AdapterJWKSFile
	}
	if over.AdapterJWKSURL != "" {
		out.AdapterJWKSURL = over.AdapterJWKSURL
	}
	if over.ExecutionCheckURL != "" {
		out.ExecutionCheckURL = over.ExecutionCheckURL
	}
	return out
}

func applyDefaultSourceProvider(s *SourcesConfig) {
	def := strings.TrimSpace(s.DefaultProvider)
	if def == "" {
		return
	}
	for _, spec := range []*SourceSpec{
		&s.Targets, &s.BusinessLines, &s.Shards, &s.Pricing, &s.Providers, &s.AdapterCatalog, &s.MCP,
	} {
		if spec.Provider == "" && !spec.Config.IsZero() {
			spec.Provider = def
		}
	}
}

func expandConfigStrings(c *Config) error {
	fields := []*string{
		&c.Profile,
		&c.Runtime.Addr,
		&c.Runtime.PeerAddr,
		&c.Runtime.PeerAdvertise,
		&c.Runtime.DrainTimeout,
		&c.Runtime.LeaseTTL,
		&c.Runtime.UsageRetention,
		&c.Runtime.CallPlaybackGrace,
		&c.Runtime.Workers.Pool,
		&c.Sources.DefaultProvider,
		&c.Strategies.Adapters.A2AAdapterURL,
		&c.Strategies.Adapters.A2AConfig,
		&c.Strategies.Adapters.AdapterAddr,
		&c.Strategies.Adapters.AdapterURL,
		&c.Strategies.Adapters.AdapterJWKSFile,
		&c.Strategies.Adapters.AdapterJWKSURL,
		&c.Strategies.Adapters.ExecutionCheckURL,
	}
	for _, ptr := range fields {
		if *ptr == "" {
			continue
		}
		expanded, err := expandStrictEnv(*ptr)
		if err != nil {
			return fmt.Errorf("invalid config environment reference: %w", err)
		}
		*ptr = expanded
	}
	for id, rawURL := range c.Strategies.Adapters.Endpoints {
		expanded, err := expandStrictEnv(rawURL)
		if err != nil {
			return fmt.Errorf("invalid config environment reference in adapters.endpoints[%q]: %w", id, err)
		}
		c.Strategies.Adapters.Endpoints[id] = expanded
	}
	return nil
}

// BoolPtr is a convenience helper for constructing Profile default pointers.
func BoolPtr(v bool) *bool { return &v }

// IntPtr is a convenience helper for constructing Profile default pointers.
func IntPtr(v int) *int { return &v }
