package builtins

import (
	"errors"
	"os"
	"strings"

	"github.com/ruipengliu/yanshi/server"
)

// LocalProfile returns the zero-config single-process local development Profile.
// Running `yanshi serve` without flags or config activates this Profile.
func LocalProfile() server.Profile {
	return server.Profile{
		Name:        "local",
		Description: "Zero-config local development profile (in-memory storage, local artifacts, loopback no-auth)",
		Defaults: server.Config{
			Version:    server.SchemaVersion,
			Profile:    "local",
			Production: server.BoolPtr(false),
			Roles:      []string{"all"},
			Runtime: server.RuntimeConfig{
				Addr:           "127.0.0.1:8080",
				DrainTimeout:   "20s",
				LeaseTTL:       "10s",
				UsageRetention: "9600h",
				Workers: server.WorkersConfig{
					Count:              server.IntPtr(4),
					Interactive:        server.IntPtr(-1),
					Pool:               "mixed",
					SandboxControllers: server.IntPtr(2),
				},
			},
			Sources: server.SourcesConfig{
				DefaultProvider: "file",
				Targets: server.SourceSpec{
					Provider: "file",
					Config: server.RawYAMLFromValue(FileSourceConfig{
						Dirs:       []string{"targets"},
						Extensions: []string{".yaml", ".yml"},
						Optional:   true,
						Watch:      "sighup",
					}),
				},
				MCP: server.SourceSpec{
					Provider: "file",
					Config: server.RawYAMLFromValue(FileSourceConfig{
						Dir:        "mcp",
						Extensions: []string{".yaml", ".yml"},
						Optional:   true,
					}),
				},
			},
			Strategies: server.StrategiesConfig{
				Storage:    server.StrategySpec{Provider: "memory"},
				EventBus:   server.StrategySpec{Provider: "memory"},
				LiveBus:    server.StrategySpec{Provider: "memory"},
				Blob:       server.StrategySpec{Provider: "fs", Config: server.RawYAMLFromValue(FSBlobConfig{Dir: "data/artifacts"})},
				Sandbox:    server.StrategySpec{Provider: "none"},
				Auth:       server.StrategySpec{Provider: "none", Config: server.RawYAMLFromValue(AuthConfig{Audience: "yanshi"})},
				KMS:        server.StrategySpec{Provider: "dev-ephemeral"},
				Secrets:    server.StrategySpec{Provider: "dev"},
				Moderation: server.StrategySpec{Provider: "none"},
				Disclosure: server.StrategySpec{Provider: "none"},
				Relay:      server.StrategySpec{Provider: "deny-all"},
				RateLimit:  server.StrategySpec{Provider: "memory"},
				Admission:  server.StrategySpec{Provider: "queue"},
				Model:      server.StrategySpec{Provider: "builtin"},
				Notify: server.NotifyConfig{
					Pusher: server.StrategySpec{Provider: "log"},
					Waker:  server.StrategySpec{Provider: "none"},
				},
				Observability: server.ObservabilityConfig{
					Logging: server.StrategySpec{Provider: "slog-text"},
					Tracing: server.StrategySpec{Provider: "noop"},
					Metrics: server.StrategySpec{Provider: "prometheus-http"},
				},
			},
		},
	}
}

// SelfHostProfile returns the hardened open-source production Profile backed by
// PostgreSQL, S3-compatible object storage, Kubernetes sandboxes, JWT auth, and PEM keys.
func SelfHostProfile() server.Profile {
	return server.Profile{
		Name:        "selfhost",
		Description: "Hardened self-hosted production profile (PostgreSQL, S3, K8s sandbox, JWT, PEM keys)",
		Defaults: server.Config{
			Version:    server.SchemaVersion,
			Profile:    "selfhost",
			Production: server.BoolPtr(true),
			Roles:      []string{"all"},
			Runtime: server.RuntimeConfig{
				Addr:           "0.0.0.0:8080",
				PeerAddr:       "0.0.0.0:7070",
				DrainTimeout:   "30s",
				LeaseTTL:       "10s",
				UsageRetention: "9600h",
				Workers: server.WorkersConfig{
					Count:              server.IntPtr(8),
					Interactive:        server.IntPtr(-1),
					Pool:               "mixed",
					SandboxControllers: server.IntPtr(2),
				},
			},
			Sources: server.SourcesConfig{
				DefaultProvider: "file",
			},
			Strategies: server.StrategiesConfig{
				Storage: server.StrategySpec{
					Provider: "postgres",
					Config: server.RawYAMLFromValue(PostgresStorageConfig{
						MigrateOnStart: server.BoolPtr(false),
						NotifyShards:   16,
					}),
				},
				EventBus: server.StrategySpec{Provider: "pg-listen"},
				LiveBus:  server.StrategySpec{Provider: "peer-http"},
				Blob: server.StrategySpec{
					Provider: "s3",
					Config:   server.RawYAMLFromValue(S3BlobConfig{UseSSL: true}),
				},
				Sandbox:    server.StrategySpec{Provider: "k8s"},
				Auth:       server.StrategySpec{Provider: "jwt", Config: server.RawYAMLFromValue(AuthConfig{Audience: "yanshi"})},
				KMS:        server.StrategySpec{Provider: "pem-files"},
				Secrets:    server.StrategySpec{Provider: "file-env"},
				Moderation: server.StrategySpec{Provider: "http"},
				Disclosure: server.StrategySpec{Provider: "none"},
				Relay:      server.StrategySpec{Provider: "deny-all"},
				RateLimit:  server.StrategySpec{Provider: "memory"},
				Admission:  server.StrategySpec{Provider: "queue"},
				Model:      server.StrategySpec{Provider: "builtin"},
				Notify: server.NotifyConfig{
					Pusher: server.StrategySpec{Provider: "log"},
					Waker:  server.StrategySpec{Provider: "none"},
				},
				Observability: server.ObservabilityConfig{
					Logging: server.StrategySpec{Provider: "slog-json"},
					Tracing: server.StrategySpec{Provider: "otlp-http"},
					Metrics: server.StrategySpec{Provider: "prometheus-http"},
				},
			},
		},
		Validate: func(cfg *server.Config, _ server.ResolvedCapabilities) error {
			if !cfg.IsProduction() || cfg.Strategies.Storage.Provider != "postgres" {
				return nil
			}
			if cfg.Sources.Shards.Provider != "" && !cfg.Sources.Shards.Config.IsZero() {
				return nil
			}
			var pgCfg PostgresStorageConfig
			if err := cfg.Strategies.Storage.Config.AsRawConfig().Decode(&pgCfg); err != nil {
				return err
			}
			dsn := strings.TrimSpace(pgCfg.DSN)
			if dsn == "" {
				dsn = strings.TrimSpace(os.Getenv("YANSHI_PG_DSN"))
			}
			if dsn == "" || dsn == DevPGDSN {
				return errors.New("production postgres requires a deployment dsn or sources.shards")
			}
			return nil
		},
	}
}
