package server

import (
	"bytes"
	"context"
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
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
)

// SchemaVersion is the required YAML v1 schema version for Yanshi configs.
const SchemaVersion = 1

// DefaultProfileName is activated when neither -config nor -profile is supplied.
const DefaultProfileName = "local"

// Config is the declarative YAML v1 configuration schema for the L0 runtime.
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
	Addr         string        `yaml:"addr"`
	MetricsAddr  string        `yaml:"metrics_addr"`
	DrainTimeout string        `yaml:"drain_timeout"`
	LeaseTTL     string        `yaml:"lease_ttl"`
	Schedules    *bool         `yaml:"schedules"`
	Workers      WorkersConfig `yaml:"workers"`
	Debug        DebugConfig   `yaml:"debug"`
}

// WorkersConfig configures worker concurrency and pool partitioning.
type WorkersConfig struct {
	Count         *int     `yaml:"count"`
	Interactive   *int     `yaml:"interactive"`
	Pool          string   `yaml:"pool"`
	BusinessLines []string `yaml:"business_lines"`
}

// DebugConfig holds development-only toggles rejected in production mode.
type DebugConfig struct {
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
	Targets        SourceSpec `yaml:"targets"`
	BusinessLines  SourceSpec `yaml:"businesslines"`
	AdapterCatalog SourceSpec `yaml:"adapter_catalog"`
}

// StrategySpec selects a registered strategy provider and passes its opaque config.
type StrategySpec struct {
	Provider string  `yaml:"provider"`
	Config   RawYAML `yaml:"config"`
}

// AdapterEndpointConfig configures one external HTTP v1 effect adapter endpoint.
type AdapterEndpointConfig struct {
	Endpoint string `yaml:"endpoint"`
	Token    string `yaml:"token"`
}

// StrategiesConfig collects all pluggable L0 strategy domains.
type StrategiesConfig struct {
	Storage       StrategySpec                     `yaml:"storage"`
	EventBus      StrategySpec                     `yaml:"eventbus"`
	LiveBus       StrategySpec                     `yaml:"livebus"`
	Blob          StrategySpec                     `yaml:"blob"`
	Auth          StrategySpec                     `yaml:"auth"`
	KMS           StrategySpec                     `yaml:"kms"`
	Secrets       StrategySpec                     `yaml:"secrets"`
	Policy        StrategySpec                     `yaml:"policy"`
	RateLimit     StrategySpec                     `yaml:"ratelimit"`
	Admission     StrategySpec                     `yaml:"admission"`
	Adapters      map[string]AdapterEndpointConfig `yaml:"adapters"`
	Observability ObservabilityConfig              `yaml:"observability"`
}

// ObservabilityConfig configures logging, tracing, and metrics strategies.
type ObservabilityConfig struct {
	Logging StrategySpec `yaml:"logging"`
	Tracing StrategySpec `yaml:"tracing"`
	Metrics StrategySpec `yaml:"metrics"`
}

// LoadOptions specifies minimal CLI overrides applied on top of YAML v1 and Profile defaults.
type LoadOptions struct {
	ConfigPath      string
	ProfileOverride string
	RolesOverride   []string
}

// LoadConfig reads an optional YAML v1 config file, merges it with the selected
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

// LoadConfigBytes parses YAML v1 bytes (or empty bytes for zero-config mode),
// merges Profile defaults, derives companion buses when omitted, and applies
// CLI profile/roles overrides.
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
	applyDefaultBuses(&merged, reg)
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
				return nil, errors.New("unknown role (want gateway, worker, janitor, or all)")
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

// SchedulesEnabled reports whether built-in one-shot session schedules are enabled (default true).
func (c *Config) SchedulesEnabled() bool {
	return c == nil || c.Runtime.Schedules == nil || *c.Runtime.Schedules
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
	if over.MetricsAddr != "" {
		out.MetricsAddr = over.MetricsAddr
	}
	if over.DrainTimeout != "" {
		out.DrainTimeout = over.DrainTimeout
	}
	if over.LeaseTTL != "" {
		out.LeaseTTL = over.LeaseTTL
	}
	if over.Schedules != nil {
		v := *over.Schedules
		out.Schedules = &v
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

func mergeSourceSpec(base, over SourceSpec) SourceSpec {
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

func mergeSources(base, over SourcesConfig) SourcesConfig {
	out := base
	out.Targets = mergeSourceSpec(base.Targets, over.Targets)
	out.BusinessLines = mergeSourceSpec(base.BusinessLines, over.BusinessLines)
	out.AdapterCatalog = mergeSourceSpec(base.AdapterCatalog, over.AdapterCatalog)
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
	out.Auth = mergeStrategySpec(base.Auth, over.Auth)
	out.KMS = mergeStrategySpec(base.KMS, over.KMS)
	out.Secrets = mergeStrategySpec(base.Secrets, over.Secrets)
	out.Policy = mergeStrategySpec(base.Policy, over.Policy)
	out.RateLimit = mergeStrategySpec(base.RateLimit, over.RateLimit)
	out.Admission = mergeStrategySpec(base.Admission, over.Admission)
	out.Adapters = mergeAdapters(base.Adapters, over.Adapters)
	out.Observability.Logging = mergeStrategySpec(base.Observability.Logging, over.Observability.Logging)
	out.Observability.Tracing = mergeStrategySpec(base.Observability.Tracing, over.Observability.Tracing)
	out.Observability.Metrics = mergeStrategySpec(base.Observability.Metrics, over.Observability.Metrics)
	return out
}

func mergeAdapters(base, over map[string]AdapterEndpointConfig) map[string]AdapterEndpointConfig {
	if len(base) == 0 && len(over) == 0 {
		return nil
	}
	out := make(map[string]AdapterEndpointConfig, len(base)+len(over))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range over {
		out[k] = v
	}
	return out
}

func applyDefaultSourceProvider(s *SourcesConfig) {
	for _, spec := range []*SourceSpec{
		&s.Targets, &s.BusinessLines, &s.AdapterCatalog,
	} {
		if strings.TrimSpace(spec.Provider) == "" && !spec.Config.IsZero() {
			spec.Provider = "file"
		}
	}
}

func applyDefaultBuses(cfg *Config, reg *Registry) {
	if cfg == nil || reg == nil {
		return
	}
	storageProv := strings.TrimSpace(cfg.Strategies.Storage.Provider)
	if storageProv == "" {
		return
	}
	meta, ok := reg.Strategy(DomainStorage, storageProv)
	if !ok {
		return
	}
	if strings.TrimSpace(cfg.Strategies.EventBus.Provider) == "" && meta.DefaultEventBus != "" {
		cfg.Strategies.EventBus.Provider = meta.DefaultEventBus
	}
	if strings.TrimSpace(cfg.Strategies.LiveBus.Provider) == "" && meta.DefaultLiveBus != "" {
		cfg.Strategies.LiveBus.Provider = meta.DefaultLiveBus
	}
}

func expandConfigStrings(c *Config) error {
	fields := []*string{
		&c.Profile,
		&c.Runtime.Addr,
		&c.Runtime.MetricsAddr,
		&c.Runtime.DrainTimeout,
		&c.Runtime.LeaseTTL,
		&c.Runtime.Workers.Pool,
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
	for id, ep := range c.Strategies.Adapters {
		if ep.Endpoint != "" {
			expanded, err := expandStrictEnv(ep.Endpoint)
			if err != nil {
				return fmt.Errorf("invalid config environment reference in adapters[%q].endpoint: %w", id, err)
			}
			ep.Endpoint = expanded
		}
		if ep.Token != "" {
			expanded, err := expandStrictEnv(ep.Token)
			if err != nil {
				return fmt.Errorf("invalid config environment reference in adapters[%q].token: %w", id, err)
			}
			ep.Token = expanded
		}
		c.Strategies.Adapters[id] = ep
	}
	return nil
}

// IsSecretRef reports whether value carries an explicit SecretStore reference
// scheme (env:, file:, vault:, kms:, or secret:).
func IsSecretRef(value string) bool {
	v := strings.TrimSpace(value)
	for _, prefix := range []string{"env:", "file:", "vault:", "kms:", "secret:"} {
		if strings.HasPrefix(v, prefix) {
			return true
		}
	}
	return false
}

// ResolveCredential resolves a credential or DSN value through store.
//
// If value carries an explicit secret reference scheme (env:, file:, vault:,
// kms:, secret:), store.Resolve is invoked (failing closed when store is nil or
// resolution fails; env: falls back to os.LookupEnv when store is nil).
// If value is a non-empty literal, it is returned directly.
// If value is empty and defaultRef is non-empty, defaultRef is attempted and
// secrets.ErrNotFound yields ("", nil) so callers control whether absence is fatal.
func ResolveCredential(ctx context.Context, store spisecrets.SecretStore, value, defaultRef string) (string, error) {
	v := strings.TrimSpace(value)
	if v != "" {
		if !IsSecretRef(v) {
			return v, nil
		}
		if store != nil {
			b, err := store.Resolve(ctx, v)
			if err != nil {
				return "", err
			}
			return strings.TrimSpace(string(b)), nil
		}
		if envName, ok := strings.CutPrefix(v, "env:"); ok {
			val, exists := os.LookupEnv(strings.TrimSpace(envName))
			if !exists || strings.TrimSpace(val) == "" {
				return "", spisecrets.ErrNotFound
			}
			return strings.TrimSpace(val), nil
		}
		return "", spisecrets.ErrInvalid
	}
	ref := strings.TrimSpace(defaultRef)
	if ref == "" {
		return "", nil
	}
	if store != nil {
		b, err := store.Resolve(ctx, ref)
		if errors.Is(err, spisecrets.ErrNotFound) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(string(b)), nil
	}
	if envName, ok := strings.CutPrefix(ref, "env:"); ok {
		return strings.TrimSpace(os.Getenv(strings.TrimSpace(envName))), nil
	}
	return "", nil
}

// HasStaticCredential checks during synchronous preflight whether a credential
// is configured directly, via an env: reference (or defaultEnv), or delegated
// to a non-env SecretStore reference (file:/vault:/kms:/secret:).
func HasStaticCredential(value, defaultEnv string) bool {
	v := strings.TrimSpace(value)
	if v == "" {
		return defaultEnv != "" && strings.TrimSpace(os.Getenv(defaultEnv)) != ""
	}
	if envName, ok := strings.CutPrefix(v, "env:"); ok {
		name := strings.TrimSpace(envName)
		return name != "" && strings.TrimSpace(os.Getenv(name)) != ""
	}
	return true
}

// BoolPtr is a convenience helper for constructing Profile default pointers.
func BoolPtr(v bool) *bool { return &v }

// IntPtr is a convenience helper for constructing Profile default pointers.
func IntPtr(v int) *int { return &v }
