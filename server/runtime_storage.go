package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/fsblob"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/s3blob"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	spistorage "github.com/ruipengliu/yanshi/spi/storage"
)

type storageRuntime struct {
	backend spistorage.Backend
	wiring.Stores
}

func (s *storageRuntime) metering(prices *usage.PriceList, limits map[string]usage.Limits, logger *slog.Logger) (*usage.Meter, *usage.Quotas) {
	spent := usage.NewSpentCache(s.Usage, 5*time.Second, clock.Real{})
	if len(limits) == 0 {
		return &usage.Meter{Store: s.Usage, Prices: prices, Deletions: s.Deletions, Logger: logger}, &usage.Quotas{Store: spent, Limits: limits}
	}
	return &usage.Meter{Store: spent, Prices: prices, Deletions: s.Deletions, Logger: logger}, &usage.Quotas{Store: spent, Limits: limits}
}

func openRuntimeStorage(ctx context.Context, reg *Registry, cfg *Config, cs *catalogSources, clk clock.Clock, logger *slog.Logger) (*storageRuntime, func(), error) {
	provider, ok := reg.StorageProvider(cfg.Strategies.Storage.Provider)
	if !ok {
		return nil, nil, fmt.Errorf("unknown strategies.storage provider %q", cfg.Strategies.Storage.Provider)
	}
	var shardsBytes []byte
	if cs != nil && cs.shards != nil {
		doc, err := cs.shards.Load(ctx)
		if err != nil && !errors.Is(err, spiconfig.ErrNotFound) {
			return nil, nil, fmt.Errorf("load sources.shards: %w", err)
		}
		shardsBytes = doc.Single
	}
	var customBus eventbus.Bus
	if ebName := cfg.Strategies.EventBus.Provider; ebName != "" {
		if ebFactory, ok := reg.EventBusFactory(ebName); ok {
			bus, err := ebFactory(ctx, cfg.Strategies.EventBus.Config.AsRawConfig(), eventbus.OpenOptions{Logger: logger})
			if err != nil {
				return nil, nil, fmt.Errorf("open strategies.eventbus %q: %w", ebName, err)
			}
			customBus = bus
		}
	}
	var nowFn func() time.Time
	if clk != nil {
		nowFn = clk.Now
	}
	backend, err := provider.Open(ctx, cfg.Strategies.Storage.Config.AsRawConfig(), spistorage.OpenOptions{
		Logger:       logger,
		ShardsConfig: shardsBytes,
		Now:          nowFn,
		EventBus:     customBus,
	})
	if err != nil {
		return nil, nil, err
	}
	var stores wiring.Stores
	if fast, ok := backend.(interface{ WiringStores() wiring.Stores }); ok {
		stores = fast.WiringStores()
	} else {
		stores = bridgeExternalStorage(backend, clk)
	}
	if customBus != nil && stores.EventBus == nil {
		stores.EventBus = customBus
	}
	return &storageRuntime{
			backend: backend,
			Stores:  stores,
		}, func() {
			_ = backend.Close()
		}, nil
}

func openArtifactsAndSandbox(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, logger *slog.Logger) (artifact.BlobStore, sandbox.Provider, []any, error) {
	var blobs artifact.BlobStore
	if reg != nil {
		if blobFactory, ok := reg.BlobFactory(cfg.Strategies.Blob.Provider); ok {
			st, err := blobFactory(ctx, cfg.Strategies.Blob.Config.AsRawConfig(), spiblob.BuildOptions{
				Production: spi.ProductionMode(cfg.IsProduction()),
				Logger:     logger,
			})
			if err != nil {
				return nil, nil, nil, fmt.Errorf("strategies.blob %q: %w", cfg.Strategies.Blob.Provider, err)
			}
			blobs = adaptSPIBlobStore(st)
		}
	}
	if blobs == nil {
		switch cfg.Strategies.Blob.Provider {
		case "fs":
			var fc struct {
				Dir string `yaml:"dir"`
			}
			if err := cfg.Strategies.Blob.Config.AsRawConfig().Decode(&fc); err != nil {
				return nil, nil, nil, err
			}
			dir := fc.Dir
			if dir == "" {
				dir = "data/artifacts"
			}
			blobs = fsblob.Store{Dir: dir}
		case "s3":
			var sc struct {
				Endpoint string `yaml:"endpoint"`
				Bucket   string `yaml:"bucket"`
				UseSSL   bool   `yaml:"use_ssl"`
				IAMAuth  bool   `yaml:"iam_auth"`
			}
			if err := cfg.Strategies.Blob.Config.AsRawConfig().Decode(&sc); err != nil {
				return nil, nil, nil, err
			}
			endpoint := sc.Endpoint
			if endpoint == "" {
				endpoint = cli.EnvOr("YANSHI_S3_ENDPOINT", "127.0.0.1:58333")
			}
			bucket := sc.Bucket
			if bucket == "" {
				bucket = cli.EnvOr("YANSHI_S3_BUCKET", "yanshi-artifacts")
			}
			var ak, sk string
			if !sc.IAMAuth {
				ak = cli.EnvOr("YANSHI_S3_ACCESS_KEY", "yanshi")
				sk = cli.EnvOr("YANSHI_S3_SECRET_KEY", "yanshi-dev-secret")
			}
			s3, err := s3blob.New(ctx, s3blob.Config{
				Endpoint: endpoint, Bucket: bucket, UseSSL: sc.UseSSL,
				AccessKey: ak, SecretKey: sk,
			})
			if err != nil {
				return nil, nil, nil, fmt.Errorf("connect s3: %w", err)
			}
			blobs = s3
		default:
			return nil, nil, nil, fmt.Errorf("unknown strategies.blob provider %q", cfg.Strategies.Blob.Provider)
		}
	}

	var (
		provider sandbox.Provider
		sbxDesc  []any
	)
	if cfg.Strategies.Sandbox.Provider != "" && cfg.Strategies.Sandbox.Provider != "none" && (roles[spi.RoleSandbox] || roles[spi.RoleJanitor]) {
		var err error
		if provider, sbxDesc, err = buildSandboxProvider(ctx, reg, cfg.Strategies.Sandbox, spi.ProductionMode(cfg.IsProduction()), blobs, logger); err != nil {
			return nil, nil, nil, fmt.Errorf("sandbox: %w", err)
		}
	}
	return blobs, provider, sbxDesc, nil
}

type readiness struct {
	st        *storageRuntime
	roles     map[spi.Role]bool
	serving   func() bool
	lifecycle *LifecycleManager
}

func (r *readiness) check(ctx context.Context) error {
	if r.lifecycle != nil {
		if err := r.lifecycle.ReadyAll(ctx); err != nil {
			return err
		}
	}
	if r.st == nil || r.st.backend == nil {
		return nil
	}
	checker := r.st.backend.Health()
	if checker == nil {
		return nil
	}
	rep := checker.CheckHealth(ctx, r.roles)
	if !rep.Ready {
		if rep.Err != nil {
			return rep.Err
		}
		return errors.New("storage backend not ready")
	}
	return nil
}

func (r *readiness) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if r.serving != nil && !r.serving() {
		http.Error(w, "not accepting work", http.StatusServiceUnavailable)
		return
	}
	if r.st != nil && r.st.backend != nil {
		if digest := r.st.backend.RoutingDigest(); digest != "" {
			w.Header().Set("X-Yanshi-Routing", digest)
		}
	}
	if r.lifecycle != nil {
		if err := r.lifecycle.ReadyAll(req.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
	}
	if r.st == nil || r.st.backend == nil || r.st.backend.Health() == nil {
		w.WriteHeader(http.StatusOK)
		return
	}
	rep := r.st.backend.Health().CheckHealth(req.Context(), r.roles)
	if rep.RoutingDigest != "" {
		w.Header().Set("X-Yanshi-Routing", rep.RoutingDigest)
	}
	if rep.Sharded {
		w.Header().Set("Content-Type", "application/json")
		if !rep.Ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ready": rep.Ready, "shards": rep.Shards})
		return
	}
	if !rep.Ready {
		msg := "storage backend not ready"
		if rep.Err != nil {
			msg = rep.Err.Error()
		}
		http.Error(w, msg, http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}
