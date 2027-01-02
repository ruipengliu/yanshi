// Package builtins registers Yanshi's default local Profile, filesystem
// ConfigSource, and minimal built-in L0 infrastructure strategies.
package builtins

import (
	"errors"
	"net/url"
	"strings"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
)

// DevPGDSN is the default local PostgreSQL DSN used by docker-compose.
const DevPGDSN = "postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable" //nolint:gosec // G101: local dev compose default

// SelfhostProfileName is the built-in production self-hosting profile preset.
const SelfhostProfileName = "selfhost"

// RegisterAll registers the default "local" and "selfhost" Profiles, the "file"
// config source, and all minimal built-in reference strategies into reg.
func RegisterAll(reg *server.Registry) {
	reg.MustRegisterProfile(LocalProfile())
	reg.MustRegisterProfile(SelfhostProfile())
	reg.MustRegisterConfigSource("file", FileSourceFactory)
	registerBuiltinStrategies(reg)
}

// LocalProfile returns the zero-config local development preset.
func LocalProfile() server.Profile {
	return server.Profile{
		Name:        server.DefaultProfileName,
		Description: "Single-process local development runtime with in-memory storage and loopback auth=none",
		Defaults: server.Config{
			Version:    server.SchemaVersion,
			Profile:    server.DefaultProfileName,
			Production: server.BoolPtr(false),
			Roles:      []string{"all"},
			Runtime: server.RuntimeConfig{
				Addr:         "127.0.0.1:8080",
				DrainTimeout: "20s",
				LeaseTTL:     "10s",
				Workers: server.WorkersConfig{
					Count: server.IntPtr(4),
					Pool:  "mixed",
				},
			},
			Strategies: server.StrategiesConfig{
				Storage:   server.StrategySpec{Provider: "memory"},
				Blob:      server.StrategySpec{Provider: "fs", Config: server.RawYAMLFromValue(FSBlobConfig{Dir: "data/artifacts"})},
				Auth:      server.StrategySpec{Provider: "none", Config: server.RawYAMLFromValue(AuthConfig{Audience: "yanshi"})},
				KMS:       server.StrategySpec{Provider: "dev-ephemeral"},
				Secrets:   server.StrategySpec{Provider: "dev"},
				Policy:    server.StrategySpec{Provider: "none"},
				Admission: server.StrategySpec{Provider: "queue"},
				RateLimit: server.StrategySpec{Provider: "memory"},
				Observability: server.ObservabilityConfig{
					Logging: server.StrategySpec{Provider: "slog-text"},
					Tracing: server.StrategySpec{Provider: "noop"},
					Metrics: server.StrategySpec{Provider: "prometheus-http"},
				},
			},
		},
	}
}

// SelfhostProfile returns the built-in production self-hosting preset backed by
// PostgreSQL, S3-compatible object storage, pg-live streaming, JWT auth, and PEM KMS.
func SelfhostProfile() server.Profile {
	return server.Profile{
		Name:        SelfhostProfileName,
		Description: "Production self-hosted runtime with PostgreSQL, S3-compatible blob storage, pg-live, JWT auth, and PEM KMS",
		Defaults: server.Config{
			Version:    server.SchemaVersion,
			Profile:    SelfhostProfileName,
			Production: server.BoolPtr(true),
			Roles:      []string{"all"},
			Runtime: server.RuntimeConfig{
				Addr:         ":8080",
				MetricsAddr:  ":9090",
				DrainTimeout: "30s",
				LeaseTTL:     "15s",
				Workers: server.WorkersConfig{
					Count: server.IntPtr(8),
					Pool:  "mixed",
				},
			},
			Strategies: server.StrategiesConfig{
				Storage: server.StrategySpec{
					Provider: "postgres",
					Config:   server.RawYAMLFromValue(PostgresStorageConfig{MigrateOnStart: server.BoolPtr(false)}),
				},
				Blob:      server.StrategySpec{Provider: "s3"},
				Auth:      server.StrategySpec{Provider: "jwt", Config: server.RawYAMLFromValue(AuthConfig{Audience: "yanshi"})},
				KMS:       server.StrategySpec{Provider: "pem-files"},
				Secrets:   server.StrategySpec{Provider: "file-env"},
				Policy:    server.StrategySpec{Provider: "none"},
				Admission: server.StrategySpec{Provider: "queue"},
				RateLimit: server.StrategySpec{Provider: "memory"},
				Observability: server.ObservabilityConfig{
					Logging: server.StrategySpec{Provider: "slog-json"},
					Tracing: server.StrategySpec{Provider: "noop"},
					Metrics: server.StrategySpec{Provider: "prometheus-http"},
				},
			},
		},
	}
}

// --- Built-in Strategy Config Structs ---

type PostgresStorageConfig struct {
	DSN            string `yaml:"dsn"`
	ListenDSN      string `yaml:"listen_dsn"`
	Shards         int    `yaml:"shards"`
	MigrateOnStart *bool  `yaml:"migrate_on_start"`
}

type PGLiveBusConfig struct {
	DSN       string `yaml:"dsn"`
	ListenDSN string `yaml:"listen_dsn"`
	Shards    int    `yaml:"shards"`
}

type FSBlobConfig struct {
	Dir string `yaml:"dir"`
}

type S3BlobConfig struct {
	Endpoint     string `yaml:"endpoint"`
	Region       string `yaml:"region"`
	Bucket       string `yaml:"bucket"`
	Prefix       string `yaml:"prefix"`
	PathStyle    *bool  `yaml:"path_style"`
	Timeout      string `yaml:"timeout"`
	AccessKey    string `yaml:"access_key"`
	SecretKey    string `yaml:"secret_key"`
	SessionToken string `yaml:"session_token"`
}

type OTLPTracingConfig struct {
	Endpoint    string `yaml:"endpoint"`
	ServiceName string `yaml:"service_name"`
	Token       string `yaml:"token"`
	Timeout     string `yaml:"timeout"`
}

type AuthConfig struct {
	Audience string `yaml:"audience"`
}

type PEMKMSConfig struct {
	Dir string `yaml:"dir"`
}

type FileEnvSecretsConfig struct {
	Dir        string `yaml:"dir"`
	SessionKey string `yaml:"session_key"`
	OutboxKeys string `yaml:"outbox_keys"`
}

type PolicyHTTPConfig struct {
	Endpoint string `yaml:"endpoint"`
	Token    string `yaml:"token"`
	Timeout  string `yaml:"timeout"`
}

type QueueAdmissionConfig struct {
	MaxActivePerUser *int   `yaml:"max_active_per_user"`
	MaxReady         *int   `yaml:"max_ready"`
	MaxWait          string `yaml:"max_wait"`
	ResumeWait       string `yaml:"resume_wait"`
}

type MemoryRateLimitConfig struct {
	UserRPS        float64 `yaml:"user_rps"`
	UserBurst      int     `yaml:"user_burst"`
	LineRPS        float64 `yaml:"line_rps"`
	LineBurst      int     `yaml:"line_burst"`
	MaxUserStreams *int    `yaml:"max_user_streams"`
}

func registerBuiltinStrategies(reg *server.Registry) {
	// Storage: memory (ephemeral), file (single-dir durable), & postgres (single-DB durable)
	server.Storage.MustRegister(reg, "memory", server.StrategyMeta{
		DefaultEventBus: "memory",
		DefaultLiveBus:  "memory",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: false, Archive: true, BackendKind: "memory"}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var empty struct{}
			return raw.Decode(&empty)
		},
	}, MemoryStorageProvider{})
	server.Storage.MustRegister(reg, "file", server.StrategyMeta{
		DefaultEventBus: "memory",
		DefaultLiveBus:  "memory",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true, Archive: true, BackendKind: "file"}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			_, err := decodeFileStorageConfig(raw)
			return err
		},
	}, FileStorageProvider{})
	server.Storage.MustRegister(reg, "postgres", server.StrategyMeta{
		DefaultEventBus: "pg-listen",
		DefaultLiveBus:  "pg-live",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true, Archive: true, BackendKind: "postgres"}, nil
		},
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg PostgresStorageConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if cfg.Shards < 0 {
				return errors.New("shards must be non-negative")
			}
			if bool(prod) && !server.HasStaticCredential(cfg.DSN, "YANSHI_PG_DSN") {
				return errors.New("production postgres storage requires dsn in config or YANSHI_PG_DSN")
			}
			return nil
		},
	}, PostgresStorageProvider{})

	// EventBus: memory & pg-listen
	server.EventBus.MustRegister(reg, "memory", server.StrategyMeta{}, memoryEventBusFactory)
	server.EventBus.MustRegister(reg, "pg-listen", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{RequiresStorage: "postgres"}, nil
		},
	}, pgListenEventBusFactory)

	// LiveBus: memory & pg-live (cross-instance PostgreSQL LISTEN/NOTIFY)
	server.LiveBus.MustRegister(reg, "memory", server.StrategyMeta{}, memoryLiveBusFactory)
	server.LiveBus.MustRegister(reg, "pg-live", server.StrategyMeta{
		Capabilities: func(raw spi.RawConfig) (spi.Capabilities, error) {
			var cfg PGLiveBusConfig
			if err := raw.Decode(&cfg); err != nil {
				return spi.Capabilities{}, err
			}
			req := "postgres"
			if strings.TrimSpace(cfg.DSN) != "" {
				req = ""
			}
			return spi.Capabilities{RequiresStorage: req}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg PGLiveBusConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if cfg.Shards < 0 {
				return errors.New("pg-live shards must be non-negative")
			}
			return nil
		},
	}, pgLiveBusFactory)

	// Blob: fs (local filesystem) & s3 (zero-SDK S3-compatible object store)
	server.Blob.MustRegister(reg, "fs", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: false, EncryptedTransit: false}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg FSBlobConfig
			return raw.Decode(&cfg)
		},
	}, fsBlobFactory)
	server.Blob.MustRegister(reg, "s3", server.StrategyMeta{
		Capabilities: func(raw spi.RawConfig) (spi.Capabilities, error) {
			var cfg S3BlobConfig
			if err := raw.Decode(&cfg); err != nil {
				return spi.Capabilities{}, err
			}
			u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
			encrypted := err == nil && u.Scheme == "https"
			return spi.Capabilities{Durable: true, EncryptedTransit: encrypted}, nil
		},
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg S3BlobConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 0); err != nil {
				return err
			}
			u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
			if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
				return errors.New("blob s3 requires a valid http(s) endpoint")
			}
			if u.RawQuery != "" || u.Fragment != "" {
				return errors.New("blob s3 endpoint must not contain query or fragment")
			}
			if strings.TrimSpace(cfg.Bucket) == "" {
				return errors.New("blob s3 requires bucket")
			}
			if prod && u.Scheme != "https" {
				return errors.New("production blob s3 requires https endpoint")
			}
			if bool(prod) && (!server.HasStaticCredential(cfg.AccessKey, "YANSHI_S3_ACCESS_KEY_ID") ||
				!server.HasStaticCredential(cfg.SecretKey, "YANSHI_S3_SECRET_ACCESS_KEY")) {
				return errors.New("production blob s3 requires access_key and secret_key (or YANSHI_S3_ACCESS_KEY_ID / YANSHI_S3_SECRET_ACCESS_KEY)")
			}
			return nil
		},
	}, s3BlobFactory)

	// Auth: none & jwt (standard spi/auth.Factory dogfooding)
	server.Auth.MustRegister(reg, "none", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Authenticated: false}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg AuthConfig
			return raw.Decode(&cfg)
		},
	}, noneAuthFactory)
	server.Auth.MustRegister(reg, "jwt", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Authenticated: true}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg AuthConfig
			return raw.Decode(&cfg)
		},
	}, jwtAuthFactory)

	// KMS: dev-ephemeral & pem-files
	server.KMS.MustRegister(reg, "dev-ephemeral", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{ControlledKeys: false}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var empty struct{}
			return raw.Decode(&empty)
		},
	}, devEphemeralKMSFactory)
	server.KMS.MustRegister(reg, "pem-files", server.StrategyMeta{
		Capabilities: func(raw spi.RawConfig) (spi.Capabilities, error) {
			var cfg PEMKMSConfig
			if err := raw.Decode(&cfg); err != nil {
				return spi.Capabilities{}, err
			}
			return spi.Capabilities{ControlledKeys: strings.TrimSpace(cfg.Dir) != ""}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg PEMKMSConfig
			return raw.Decode(&cfg)
		},
	}, pemFilesKMSFactory)

	// Secrets: dev & file-env
	server.Secrets.MustRegister(reg, "dev", server.StrategyMeta{}, devSecretsFactory)
	server.Secrets.MustRegister(reg, "file-env", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg FileEnvSecretsConfig
			return raw.Decode(&cfg)
		},
	}, fileEnvSecretsFactory)

	// Unified Fail-Closed Policy: none & http
	server.Policy.MustRegister(reg, "none", server.StrategyMeta{}, nonePolicyFactory)
	server.Policy.MustRegister(reg, "http", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg PolicyHTTPConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 0); err != nil {
				return err
			}
			u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
			if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
				return errors.New("policy http requires a valid http(s) endpoint")
			}
			if prod {
				if u.Scheme != "https" {
					return errors.New("production policy http requires https endpoint")
				}
				if !server.HasStaticCredential(cfg.Token, "YANSHI_POLICY_TOKEN") {
					return errors.New("production policy http requires bearer token (token or YANSHI_POLICY_TOKEN)")
				}
			}
			return nil
		},
	}, httpPolicyFactory)

	// Admission: queue (standard spi/policy.AdmissionFactory dogfooding)
	server.Admission.MustRegister(reg, "queue", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg QueueAdmissionConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if cfg.MaxActivePerUser != nil && *cfg.MaxActivePerUser < 0 {
				return errors.New("max_active_per_user must be non-negative")
			}
			if cfg.MaxReady != nil && *cfg.MaxReady < 0 {
				return errors.New("max_ready must be non-negative")
			}
			if _, err := server.ParseDuration(cfg.MaxWait, 0); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.ResumeWait, 0); err != nil {
				return err
			}
			return nil
		},
	}, queueAdmissionFactory)

	// RateLimit: memory
	server.RateLimit.MustRegister(reg, "memory", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg MemoryRateLimitConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if cfg.UserRPS < 0 || cfg.LineRPS < 0 || cfg.UserBurst < 0 || cfg.LineBurst < 0 {
				return errors.New("ratelimit values must be non-negative")
			}
			if cfg.MaxUserStreams != nil && *cfg.MaxUserStreams < 0 {
				return errors.New("max_user_streams must be non-negative")
			}
			return nil
		},
	}, memoryRateLimitFactory)

	// Observability: slog-text, slog-json, noop/otlp-http tracing, prometheus-http metrics
	server.Logging.MustRegister(reg, "slog-text", server.StrategyMeta{}, slogTextFactory)
	server.Logging.MustRegister(reg, "slog-json", server.StrategyMeta{}, slogJSONFactory)
	server.Tracing.MustRegister(reg, "noop", server.StrategyMeta{}, noopTracingFactory)
	server.Tracing.MustRegister(reg, "otlp-http", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg OTLPTracingConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 0); err != nil {
				return err
			}
			u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
			if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
				return errors.New("otlp-http requires a valid http(s) endpoint")
			}
			if prod && u.Scheme != "https" {
				return errors.New("production otlp-http requires https endpoint")
			}
			return nil
		},
	}, otlpHTTPTracingFactory)
	server.Metrics.MustRegister(reg, "prometheus-http", server.StrategyMeta{}, prometheusMetricsFactory)
}
