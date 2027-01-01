// Package builtins registers Yanshi's default local Profile, filesystem
// ConfigSource, and minimal built-in L0 infrastructure strategies.
package builtins

import (
	"errors"
	"net/url"
	"os"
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
				EventBus:  server.StrategySpec{Provider: "memory"},
				LiveBus:   server.StrategySpec{Provider: "memory"},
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
				EventBus:  server.StrategySpec{Provider: "pg-listen"},
				LiveBus:   server.StrategySpec{Provider: "pg-live"},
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
	NotifyShards   int    `yaml:"notify_shards"`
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
	Endpoint        string `yaml:"endpoint"`
	Region          string `yaml:"region"`
	Bucket          string `yaml:"bucket"`
	Prefix          string `yaml:"prefix"`
	PathStyle       *bool  `yaml:"path_style"`
	Timeout         string `yaml:"timeout"`
	AccessKeyEnv    string `yaml:"access_key_env"`
	SecretKeyEnv    string `yaml:"secret_key_env"`
	SessionTokenEnv string `yaml:"session_token_env"`
}

type OTLPTracingConfig struct {
	Endpoint      string `yaml:"endpoint"`
	ServiceName   string `yaml:"service_name"`
	TokenEnv      string `yaml:"token_env"`
	Timeout       string `yaml:"timeout"`
	BatchSize     int    `yaml:"batch_size"`
	FlushInterval string `yaml:"flush_interval"`
	QueueSize     int    `yaml:"queue_size"`
}

type AuthConfig struct {
	Audience string `yaml:"audience"`
}

type PEMKMSConfig struct {
	StepDir      string `yaml:"step_dir"`
	ApprovalDir  string `yaml:"approval_dir"`
	ExecutionDir string `yaml:"execution_dir"`
}

type FileEnvSecretsConfig struct {
	SessionKeyFile string `yaml:"session_key_file"`
	OutboxKeysFile string `yaml:"outbox_keys_file"`
}

type PolicyHTTPConfig struct {
	URL      string `yaml:"url"`
	TokenEnv string `yaml:"token_env"`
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
	reg.MustRegisterStorage("memory", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: false}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var empty struct{}
			return raw.Decode(&empty)
		},
	}, MemoryStorageProvider{})
	reg.MustRegisterStorage("file", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			_, err := decodeFileStorageConfig(raw)
			return err
		},
	}, FileStorageProvider{})
	reg.MustRegisterStorage("postgres", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true}, nil
		},
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg PostgresStorageConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if cfg.NotifyShards < 0 {
				return errors.New("notify_shards must be non-negative")
			}
			if prod && cfg.explicitDSN() == "" {
				return errors.New("production postgres storage requires dsn in config or YANSHI_PG_DSN")
			}
			return nil
		},
	}, PostgresStorageProvider{})

	// EventBus: memory & pg-listen
	reg.MustRegisterEventBus("memory", server.StrategyMeta{}, memoryEventBusFactory)
	reg.MustRegisterEventBus("pg-listen", server.StrategyMeta{}, pgListenEventBusFactory)

	// LiveBus: memory & pg-live (cross-instance PostgreSQL LISTEN/NOTIFY)
	reg.MustRegisterLiveBus("memory", server.StrategyMeta{}, memoryLiveBusFactory)
	reg.MustRegisterLiveBus("pg-live", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg PGLiveBusConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if cfg.Shards < 0 {
				return errors.New("pg-live shards must be non-negative")
			}
			_ = prod
			return nil
		},
	}, pgLiveBusFactory)

	// Blob: fs (local filesystem) & s3 (zero-SDK S3-compatible object store)
	reg.MustRegisterBlob("fs", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: false, EncryptedTransit: false}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg FSBlobConfig
			return raw.Decode(&cfg)
		},
	}, fsBlobFactory)
	reg.MustRegisterBlob("s3", server.StrategyMeta{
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
			accessEnv := strings.TrimSpace(cfg.AccessKeyEnv)
			if accessEnv == "" {
				accessEnv = "YANSHI_S3_ACCESS_KEY_ID"
			}
			secretEnv := strings.TrimSpace(cfg.SecretKeyEnv)
			if secretEnv == "" {
				secretEnv = "YANSHI_S3_SECRET_ACCESS_KEY" //nolint:gosec // G101: environment variable name, not a secret
			}
			if prod && (strings.TrimSpace(os.Getenv(accessEnv)) == "" || strings.TrimSpace(os.Getenv(secretEnv)) == "") {
				return errors.New("production blob s3 requires access and secret key environment variables")
			}
			return nil
		},
	}, s3BlobFactory)

	// Auth: none & jwt (built-in runtime path; custom SSO registers via RegisterAuth)
	reg.MustRegisterStrategy(server.DomainAuth, server.StrategyMeta{
		Name: "none",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Authenticated: false}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg AuthConfig
			return raw.Decode(&cfg)
		},
	})
	reg.MustRegisterStrategy(server.DomainAuth, server.StrategyMeta{
		Name: "jwt",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Authenticated: true}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg AuthConfig
			return raw.Decode(&cfg)
		},
	})

	// KMS: dev-ephemeral & pem-files
	reg.MustRegisterKMS("dev-ephemeral", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{ControlledKeys: false}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var empty struct{}
			return raw.Decode(&empty)
		},
	}, devEphemeralKMSFactory)
	reg.MustRegisterKMS("pem-files", server.StrategyMeta{
		Capabilities: func(raw spi.RawConfig) (spi.Capabilities, error) {
			var cfg PEMKMSConfig
			if err := raw.Decode(&cfg); err != nil {
				return spi.Capabilities{}, err
			}
			controlled := strings.TrimSpace(cfg.ApprovalDir) != "" || strings.TrimSpace(cfg.ExecutionDir) != ""
			return spi.Capabilities{ControlledKeys: controlled}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg PEMKMSConfig
			return raw.Decode(&cfg)
		},
	}, pemFilesKMSFactory)

	// Secrets: dev & file-env
	reg.MustRegisterSecrets("dev", server.StrategyMeta{}, devSecretsFactory)
	reg.MustRegisterSecrets("file-env", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg FileEnvSecretsConfig
			return raw.Decode(&cfg)
		},
	}, fileEnvSecretsFactory)

	// Unified Fail-Closed Policy: none & http
	reg.MustRegisterPolicy("none", server.StrategyMeta{}, nonePolicyFactory)
	reg.MustRegisterPolicy("http", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg PolicyHTTPConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 0); err != nil {
				return err
			}
			u, err := url.Parse(strings.TrimSpace(cfg.URL))
			if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
				return errors.New("policy http requires a valid http(s) url")
			}
			if prod {
				if u.Scheme != "https" {
					return errors.New("production policy http requires https url")
				}
				tokEnv := strings.TrimSpace(cfg.TokenEnv)
				if tokEnv == "" {
					tokEnv = "YANSHI_POLICY_TOKEN" //nolint:gosec // G101: environment variable name, not a secret
				}
				if strings.TrimSpace(os.Getenv(tokEnv)) == "" {
					return errors.New("production policy http requires bearer token env")
				}
			}
			return nil
		},
	}, httpPolicyFactory)

	// Admission: queue (built-in runtime path; custom overload controllers register via RegisterAdmission)
	reg.MustRegisterStrategy(server.DomainAdmission, server.StrategyMeta{
		Name: "queue",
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
	})

	// RateLimit: memory
	reg.MustRegisterRateLimit("memory", server.StrategyMeta{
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
	reg.MustRegisterLogging("slog-text", server.StrategyMeta{}, slogTextFactory)
	reg.MustRegisterLogging("slog-json", server.StrategyMeta{}, slogJSONFactory)
	reg.MustRegisterTracing("noop", server.StrategyMeta{}, noopTracingFactory)
	reg.MustRegisterTracing("otlp-http", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg OTLPTracingConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 0); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.FlushInterval, 0); err != nil {
				return err
			}
			if cfg.BatchSize < 0 || cfg.QueueSize < 0 {
				return errors.New("otlp-http batch_size and queue_size must be non-negative")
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
	reg.MustRegisterMetrics("prometheus-http", server.StrategyMeta{}, prometheusMetricsFactory)
}
