package builtins

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
)

// DevPGDSN matches the local docker-compose development PostgreSQL database.
const DevPGDSN = "postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable" //nolint:gosec // G101: local dev database DSN

// PostgresStorageConfig configures the built-in PostgreSQL storage strategy.
type PostgresStorageConfig struct {
	DSN            string `yaml:"dsn"`
	ListenDSN      string `yaml:"listen_dsn"`
	NotifyShards   int    `yaml:"notify_shards"`
	MigrateOnStart *bool  `yaml:"migrate_on_start"`
	Sharded        bool   `yaml:"sharded"`
}

// FSBlobConfig configures local filesystem artifact storage.
type FSBlobConfig struct {
	Dir string `yaml:"dir"`
}

// S3BlobConfig configures S3-compatible artifact storage.
type S3BlobConfig struct {
	Endpoint string `yaml:"endpoint"`
	Bucket   string `yaml:"bucket"`
	UseSSL   bool   `yaml:"use_ssl"`
	IAMAuth  bool   `yaml:"iam_auth"`
}

// DockerSandboxConfig configures local Docker sandbox execution.
type DockerSandboxConfig struct {
	Image            string `yaml:"image"`
	Runtime          string `yaml:"runtime"`
	WorkspaceLimitMB int    `yaml:"workspace_limit_mb"`
}

// K8sSandboxConfig configures Kubernetes Pod sandbox execution.
type K8sSandboxConfig struct {
	Image            string `yaml:"image"`
	RuntimeClass     string `yaml:"runtime_class"`
	Namespace        string `yaml:"namespace"`
	API              string `yaml:"api"`
	TokenFile        string `yaml:"token_file"`
	CAFile           string `yaml:"ca_file"`
	WorkspaceLimitMB int    `yaml:"workspace_limit_mb"`
}

// HTTPSandboxConfig configures remote HTTP SPI sandbox execution.
type HTTPSandboxConfig struct {
	URL              string `yaml:"url"`
	TokenEnv         string `yaml:"token_env"`
	WorkspaceLimitMB int    `yaml:"workspace_limit_mb"`
}

// AuthConfig configures built-in authentication providers (none / jwt).
type AuthConfig struct {
	Audience string `yaml:"audience"`
}

// PEMKMSConfig configures file-based Ed25519 role-isolated kernel key directories.
type PEMKMSConfig struct {
	ApprovalDir  string `yaml:"approval_dir"`
	ExecutionDir string `yaml:"execution_dir"`
	StepDir      string `yaml:"step_dir"`
}

// FileEnvSecretsConfig configures file/env-backed gateway secrets.
type FileEnvSecretsConfig struct {
	SessionKeyFile string `yaml:"session_key_file"`
	OutboxKeysFile string `yaml:"outbox_keys_file"`
}

// ModerationNoneConfig configures disabled moderation (with explicit prod escape hatch).
type ModerationNoneConfig struct {
	AllowUnmoderatedProduction bool `yaml:"allow_unmoderated_production"`
}

// ModerationMockConfig configures keyword-list mock moderation for development.
type ModerationMockConfig struct {
	TermsPath string `yaml:"terms_path"`
	Timeout   string `yaml:"timeout"`
}

// ModerationHTTPConfig configures HTTP webhook moderation.
type ModerationHTTPConfig struct {
	URL      string   `yaml:"url"`
	URLs     []string `yaml:"urls"`
	Timeout  string   `yaml:"timeout"`
	TokenEnv string   `yaml:"token_env"`
}

// ModerationFailoverConfig configures an ordered failover moderation chain.
type ModerationFailoverConfig struct {
	Timeout string                `yaml:"timeout"`
	Chain   []server.StrategySpec `yaml:"chain"`
}

// DisclosureHTTPConfig configures zero-PII external disclosure risk hooks.
type DisclosureHTTPConfig struct {
	URLs     []string `yaml:"urls"`
	Timeout  string   `yaml:"timeout"`
	TokenEnv string   `yaml:"token_env"`
}

// RelayStaticConfig configures a static business_line=destination allowlist.
type RelayStaticConfig struct {
	Allow []string `yaml:"allow"`
}

// RelayHTTPConfig configures an external HTTP relay policy endpoint.
type RelayHTTPConfig struct {
	URL      string `yaml:"url"`
	Timeout  string `yaml:"timeout"`
	TokenEnv string `yaml:"token_env"`
}

// MemoryRateLimitConfig configures gateway in-process token-bucket rate limits.
type MemoryRateLimitConfig struct {
	UserRPS        float64 `yaml:"user_rps"`
	UserBurst      int     `yaml:"user_burst"`
	LineRPS        float64 `yaml:"line_rps"`
	LineBurst      int     `yaml:"line_burst"`
	MaxUserStreams *int    `yaml:"max_user_streams"`
}

// QueueAdmissionConfig configures queue-based overload admission protection.
type QueueAdmissionConfig struct {
	MaxActivePerUser        *int   `yaml:"max_active_per_user"`
	MaxReady                *int   `yaml:"max_ready"`
	ClusterMaxActivePerUser *int   `yaml:"cluster_max_active_per_user"`
	ClusterMaxReady         *int   `yaml:"cluster_max_ready"`
	MaxWait                 string `yaml:"max_wait"`
	ResumeWait              string `yaml:"resume_wait"`
}

// BuiltinModelConfig configures built-in model gateway limits and speech settings.
type BuiltinModelConfig struct {
	LoopModelConcurrency int      `yaml:"loop_model_concurrency"`
	Timeout              string   `yaml:"timeout"`
	Deadline             string   `yaml:"deadline"`
	Retries              *int     `yaml:"retries"`
	Concurrency          int      `yaml:"concurrency"`
	MinBackground        *int     `yaml:"min_background"`
	RPS                  float64  `yaml:"rps"`
	BreakerThreshold     int      `yaml:"breaker_threshold"`
	BreakerCooldown      string   `yaml:"breaker_cooldown"`
	ASRModel             string   `yaml:"asr_model"`
	TTSModel             string   `yaml:"tts_model"`
	TTSVoice             string   `yaml:"tts_voice"`
	ModelLimits          []string `yaml:"model_limits"`
}

// WebhookNotifyConfig configures HMAC-signed push/wake webhooks.
type WebhookNotifyConfig struct {
	URL       string `yaml:"url"`
	SecretEnv string `yaml:"secret_env"`
}

// OTLPTracingConfig configures OTLP/HTTP trace export.
type OTLPTracingConfig struct {
	Endpoint    string            `yaml:"endpoint"`
	ServiceName string            `yaml:"service_name"`
	InstanceID  string            `yaml:"instance_id"`
	Headers     map[string]string `yaml:"headers"`
}

func registerBuiltinStrategies(reg *server.Registry) {
	// Storage strategies
	reg.MustRegisterStorage("memory", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: false, SupportsSharding: false}, nil
		},
	}, MemoryStorageProvider{})
	reg.MustRegisterStorage("postgres", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true, SupportsSharding: true}, nil
		},
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg PostgresStorageConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if cfg.NotifyShards < 0 {
				return errors.New("notify_shards must be non-negative")
			}
			if bool(prod) && cfg.MigrateOnStart != nil && *cfg.MigrateOnStart {
				return errors.New("production requires migrate_on_start=false and a separate migrate job")
			}
			return nil
		},
	}, PostgresStorageProvider{})

	// EventBus strategies
	reg.MustRegisterEventBus("memory", server.StrategyMeta{}, memoryEventBusFactory)
	reg.MustRegisterEventBus("pg-listen", server.StrategyMeta{}, pgListenEventBusFactory)

	// LiveBus strategies
	reg.MustRegisterLiveBus("memory", server.StrategyMeta{}, memoryLiveBusFactory)
	reg.MustRegisterLiveBus("peer-http", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg PeerHTTPLiveBusConfig
			return raw.Decode(&cfg)
		},
	}, peerHTTPLiveBusFactory)

	// Blob strategies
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
			return spi.Capabilities{Durable: true, EncryptedTransit: cfg.UseSSL}, nil
		},
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg S3BlobConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			hasAK := strings.TrimSpace(os.Getenv("YANSHI_S3_ACCESS_KEY")) != ""
			hasSK := strings.TrimSpace(os.Getenv("YANSHI_S3_SECRET_KEY")) != ""
			if cfg.IAMAuth && hasAK != hasSK {
				return errors.New("iam_auth forbids partial static S3 credentials")
			}
			if prod {
				if !cfg.UseSSL {
					return errors.New("production requires use_ssl=true")
				}
				if !cfg.IAMAuth && (!hasAK || !hasSK) {
					return errors.New("production requires iam_auth=true or YANSHI_S3_ACCESS_KEY and YANSHI_S3_SECRET_KEY")
				}
			}
			return nil
		},
	}, s3BlobFactory)

	// Sandbox strategies
	reg.MustRegisterSandbox("none", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{IsolatedSandbox: false}, nil
		},
	}, noneSandboxFactory)
	reg.MustRegisterSandbox("docker", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{IsolatedSandbox: false}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg DockerSandboxConfig
			return raw.Decode(&cfg)
		},
	}, dockerSandboxFactory)
	reg.MustRegisterSandbox("k8s", server.StrategyMeta{
		Capabilities: func(raw spi.RawConfig) (spi.Capabilities, error) {
			var cfg K8sSandboxConfig
			if err := raw.Decode(&cfg); err != nil {
				return spi.Capabilities{}, err
			}
			return spi.Capabilities{IsolatedSandbox: strings.TrimSpace(cfg.RuntimeClass) != ""}, nil
		},
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg K8sSandboxConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if bool(prod) && strings.TrimSpace(cfg.RuntimeClass) == "" {
				return errors.New("production k8s sandbox requires a non-empty runtime_class")
			}
			return nil
		},
	}, k8sSandboxFactory)
	reg.MustRegisterSandbox("http", server.StrategyMeta{
		Capabilities: func(raw spi.RawConfig) (spi.Capabilities, error) {
			var cfg HTTPSandboxConfig
			if err := raw.Decode(&cfg); err != nil {
				return spi.Capabilities{}, err
			}
			u := strings.TrimSpace(cfg.URL)
			if u == "" {
				u = strings.TrimSpace(os.Getenv("YANSHI_SANDBOX_HTTP_URL"))
			}
			tokEnv := cfg.TokenEnv
			if tokEnv == "" {
				tokEnv = "YANSHI_SANDBOX_HTTP_TOKEN"
			}
			isolated := isHTTPSURL(u) && strings.TrimSpace(os.Getenv(tokEnv)) != ""
			return spi.Capabilities{IsolatedSandbox: isolated, EncryptedTransit: isHTTPSURL(u)}, nil
		},
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg HTTPSandboxConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			u := strings.TrimSpace(cfg.URL)
			if u == "" {
				u = strings.TrimSpace(os.Getenv("YANSHI_SANDBOX_HTTP_URL"))
			}
			if !isHTTPOrHTTPSURL(u) {
				return errors.New("http sandbox requires a valid http(s) url")
			}
			tokEnv := cfg.TokenEnv
			if tokEnv == "" {
				tokEnv = "YANSHI_SANDBOX_HTTP_TOKEN"
			}
			if bool(prod) && (!isHTTPSURL(u) || strings.TrimSpace(os.Getenv(tokEnv)) == "") {
				return fmt.Errorf("production http sandbox requires an HTTPS url and %s", tokEnv)
			}
			return nil
		},
	}, httpSandboxFactory)

	// Auth strategies (built-in none / jwt participate in atomic businesslines hot-reload)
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

	// KMS strategies
	reg.MustRegisterKMS("dev-ephemeral", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{ControlledKeys: false}, nil
		},
	}, devEphemeralKMSFactory)
	reg.MustRegisterKMS("pem-files", server.StrategyMeta{
		Capabilities: func(raw spi.RawConfig) (spi.Capabilities, error) {
			var cfg PEMKMSConfig
			if err := raw.Decode(&cfg); err != nil {
				return spi.Capabilities{}, err
			}
			has := strings.TrimSpace(cfg.ApprovalDir) != "" && strings.TrimSpace(cfg.ExecutionDir) != ""
			return spi.Capabilities{ControlledKeys: has}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg PEMKMSConfig
			return raw.Decode(&cfg)
		},
	}, pemFilesKMSFactory)

	// Secrets strategies
	reg.MustRegisterSecrets("dev", server.StrategyMeta{}, devSecretsFactory)
	reg.MustRegisterSecrets("file-env", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg FileEnvSecretsConfig
			return raw.Decode(&cfg)
		},
	}, fileEnvSecretsFactory)

	// Moderation strategies
	reg.MustRegisterModeration("none", server.StrategyMeta{
		Capabilities: func(raw spi.RawConfig) (spi.Capabilities, error) {
			var cfg ModerationNoneConfig
			if err := raw.Decode(&cfg); err != nil {
				return spi.Capabilities{}, err
			}
			return spi.Capabilities{Moderated: cfg.AllowUnmoderatedProduction}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg ModerationNoneConfig
			return raw.Decode(&cfg)
		},
	}, noneModerationFactory)
	reg.MustRegisterModeration("mock", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Moderated: false}, nil
		},
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg ModerationMockConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 3*time.Second); err != nil {
				return err
			}
			return nil
		},
	}, mockModerationFactory)
	reg.MustRegisterModeration("http", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Moderated: true, EncryptedTransit: true}, nil
		},
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg ModerationHTTPConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 3*time.Second); err != nil {
				return err
			}
			urls := collectModerationURLs(cfg)
			if len(urls) == 0 {
				return errors.New("http moderation requires url/urls or YANSHI_MODERATION_URL")
			}
			for _, u := range urls {
				if prod {
					if !isHTTPSURL(u) {
						return errors.New("production http moderation requires HTTPS URLs")
					}
				} else if !isHTTPOrHTTPSURL(u) {
					return errors.New("http moderation requires http(s) URLs")
				}
			}
			return nil
		},
	}, httpModerationFactory)
	reg.MustRegisterModeration("failover", server.StrategyMeta{
		Capabilities: func(raw spi.RawConfig) (spi.Capabilities, error) {
			var cfg ModerationFailoverConfig
			if err := raw.Decode(&cfg); err != nil {
				return spi.Capabilities{}, err
			}
			if len(cfg.Chain) == 0 {
				return spi.Capabilities{Moderated: false}, nil
			}
			allModerated := true
			for _, item := range cfg.Chain {
				meta, ok := reg.Strategy(server.DomainModeration, item.Provider)
				if !ok || meta.Capabilities == nil {
					allModerated = false
					continue
				}
				c, err := meta.Capabilities(item.Config.AsRawConfig())
				if err != nil {
					return spi.Capabilities{}, err
				}
				if !c.Moderated {
					allModerated = false
				}
			}
			return spi.Capabilities{Moderated: allModerated}, nil
		},
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg ModerationFailoverConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 3*time.Second); err != nil {
				return err
			}
			if len(cfg.Chain) == 0 {
				return errors.New("failover moderation requires a non-empty chain")
			}
			for _, item := range cfg.Chain {
				if item.Provider == "none" {
					return errors.New("failover moderation chain cannot include none")
				}
				meta, ok := reg.Strategy(server.DomainModeration, item.Provider)
				if !ok {
					return fmt.Errorf("unknown moderation provider %q in failover chain", item.Provider)
				}
				if meta.Validate != nil {
					if err := meta.Validate(item.Config.AsRawConfig(), prod); err != nil {
						return err
					}
				}
			}
			return nil
		},
	}, failoverModerationFactory(reg))

	// Disclosure strategies
	reg.MustRegisterDisclosure("none", server.StrategyMeta{}, noneDisclosureFactory)
	reg.MustRegisterDisclosure("http", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg DisclosureHTTPConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 3*time.Second); err != nil {
				return err
			}
			for _, u := range cfg.URLs {
				if prod {
					if !isHTTPSURL(u) {
						return errors.New("production disclosure http requires HTTPS URLs")
					}
				} else if !isHTTPOrHTTPSURL(u) {
					return errors.New("disclosure http requires http(s) URLs")
				}
			}
			return nil
		},
	}, httpDisclosureFactory)

	// Relay strategies
	reg.MustRegisterRelay("deny-all", server.StrategyMeta{}, denyAllRelayFactory)
	reg.MustRegisterRelay("static", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg RelayStaticConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			for i, entry := range cfg.Allow {
				bl, dest, ok := strings.Cut(entry, "=")
				if !ok || strings.TrimSpace(bl) == "" || strings.TrimSpace(dest) == "" {
					return fmt.Errorf("invalid static relay entry #%d (want business_line=destination or *)", i+1)
				}
			}
			return nil
		},
	}, staticRelayFactory)
	reg.MustRegisterRelay("http", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg RelayHTTPConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 2*time.Second); err != nil {
				return err
			}
			if prod {
				if !isHTTPSURL(cfg.URL) {
					return errors.New("production relay http requires an HTTPS url")
				}
			} else if !isHTTPOrHTTPSURL(cfg.URL) {
				return errors.New("relay http requires an http(s) url")
			}
			return nil
		},
	}, httpRelayFactory)

	// RateLimit strategies
	reg.MustRegisterRateLimit("memory", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg MemoryRateLimitConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if cfg.UserRPS < 0 || cfg.LineRPS < 0 || cfg.UserBurst < 0 || cfg.LineBurst < 0 {
				return errors.New("rate limits must be non-negative")
			}
			if cfg.MaxUserStreams != nil && *cfg.MaxUserStreams < 0 {
				return errors.New("max_user_streams must be non-negative")
			}
			return nil
		},
	}, memoryRateLimitFactory)

	// Admission strategies (built-in queue reads live workqueue.Stats directly)
	reg.MustRegisterStrategy(server.DomainAdmission, server.StrategyMeta{
		Name: "queue",
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg QueueAdmissionConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if cfg.MaxActivePerUser != nil && *cfg.MaxActivePerUser < 0 ||
				cfg.ClusterMaxActivePerUser != nil && *cfg.ClusterMaxActivePerUser < 0 ||
				cfg.MaxReady != nil && *cfg.MaxReady < 0 ||
				cfg.ClusterMaxReady != nil && *cfg.ClusterMaxReady < 0 {
				return errors.New("admission limits must be non-negative")
			}
			if cfg.MaxActivePerUser != nil && *cfg.MaxActivePerUser > 0 && cfg.ClusterMaxActivePerUser != nil && *cfg.ClusterMaxActivePerUser > 0 {
				return errors.New("cannot set both max_active_per_user and cluster_max_active_per_user")
			}
			if cfg.MaxReady != nil && *cfg.MaxReady > 0 && cfg.ClusterMaxReady != nil && *cfg.ClusterMaxReady > 0 {
				return errors.New("cannot set both max_ready and cluster_max_ready")
			}
			maxWait, err := server.ParseDuration(cfg.MaxWait, 0)
			if err != nil {
				return err
			}
			resumeWait, err := server.ParseDuration(cfg.ResumeWait, 0)
			if err != nil {
				return err
			}
			if resumeWait > 0 && resumeWait >= maxWait {
				return errors.New("resume_wait must be zero or below max_wait")
			}
			return nil
		},
	})

	// Model strategies (built-in model gateway participates in atomic providers hot-reload)
	reg.MustRegisterStrategy(server.DomainModel, server.StrategyMeta{
		Name: "builtin",
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg BuiltinModelConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Timeout, 0); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.Deadline, 0); err != nil {
				return err
			}
			if _, err := server.ParseDuration(cfg.BreakerCooldown, 0); err != nil {
				return err
			}
			return nil
		},
	})

	// Speech strategies (optional ASR/TTS; unconfigured or "none" returns HTTP 501)
	reg.MustRegisterSpeech("none", server.StrategyMeta{}, noneSpeechFactory)

	// Realtime multimodal stream strategies (optional; "none" disables realtime sessions)
	reg.MustRegisterRealtime("none", server.StrategyMeta{}, noneRealtimeFactory)

	// Notify strategies
	reg.MustRegisterNotifyPusher("none", server.StrategyMeta{}, nonePusherFactory)
	reg.MustRegisterNotifyPusher("log", server.StrategyMeta{}, logPusherFactory)
	reg.MustRegisterNotifyPusher("webhook", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg WebhookNotifyConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			return validateWebhookConfig(cfg, "YANSHI_PUSH_WEBHOOK_SECRET", prod)
		},
	}, webhookPusherFactory)
	reg.MustRegisterNotifyWaker("none", server.StrategyMeta{}, noneWakerFactory)
	reg.MustRegisterNotifyWaker("webhook", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg WebhookNotifyConfig
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			return validateWebhookConfig(cfg, "YANSHI_WAKE_WEBHOOK_SECRET", prod)
		},
	}, webhookWakerFactory)

	// Observability strategies
	reg.MustRegisterLogging("slog-text", server.StrategyMeta{}, slogTextFactory)
	reg.MustRegisterLogging("slog-json", server.StrategyMeta{}, slogJSONFactory)
	reg.MustRegisterTracing("noop", server.StrategyMeta{}, noopTracingFactory)
	reg.MustRegisterTracing("otlp-http", server.StrategyMeta{
		Validate: func(raw spi.RawConfig, _ spi.ProductionMode) error {
			var cfg OTLPTracingConfig
			return raw.Decode(&cfg)
		},
	}, otlpHTTPTracingFactory)
	reg.MustRegisterMetrics("prometheus-http", server.StrategyMeta{}, prometheusMetricsFactory)
}

func validateWebhookConfig(cfg WebhookNotifyConfig, defaultSecretEnv string, prod spi.ProductionMode) error {
	if !isHTTPOrHTTPSURL(cfg.URL) {
		return errors.New("webhook requires a valid http(s) url")
	}
	if prod {
		envName := cfg.SecretEnv
		if envName == "" {
			envName = defaultSecretEnv
		}
		if !isHTTPSURL(cfg.URL) || strings.TrimSpace(os.Getenv(envName)) == "" {
			return fmt.Errorf("production webhook requires HTTPS url and %s", envName)
		}
	}
	return nil
}

func collectModerationURLs(cfg ModerationHTTPConfig) []string {
	var out []string
	if u := strings.TrimSpace(cfg.URL); u != "" {
		out = append(out, u)
	}
	for _, u := range cfg.URLs {
		if u = strings.TrimSpace(u); u != "" {
			out = append(out, u)
		}
	}
	if len(out) == 0 {
		for _, u := range strings.Split(os.Getenv("YANSHI_MODERATION_URL"), ",") {
			if u = strings.TrimSpace(u); u != "" {
				out = append(out, u)
			}
		}
	}
	return out
}

func isHTTPOrHTTPSURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	return err == nil && u.Hostname() != "" && u.User == nil && !strings.ContainsAny(raw, "?#\\") && (u.Scheme == "http" || u.Scheme == "https")
}

func isHTTPSURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	return err == nil && u.Hostname() != "" && u.User == nil && !strings.ContainsAny(raw, "?#\\") && u.Scheme == "https"
}
