package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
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
	if s == nil || s.Usage == nil {
		return nil, nil
	}
	spent := usage.NewSpentCache(s.Usage, 5*time.Second, clock.Real{})
	if len(limits) == 0 {
		return &usage.Meter{Store: s.Usage, Prices: prices, Deletions: s.Deletions, Logger: logger}, &usage.Quotas{Store: spent, Limits: limits}
	}
	return &usage.Meter{Store: spent, Prices: prices, Deletions: s.Deletions, Logger: logger}, &usage.Quotas{Store: spent, Limits: limits}
}

func openRuntimeStorage(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, cs *catalogSources, clk clock.Clock, logger *slog.Logger) (*storageRuntime, func(), error) {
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
	sandboxEnabled := cfg.Strategies.Sandbox.Provider != "" && cfg.Strategies.Sandbox.Provider != "none"
	var stores wiring.Stores
	if fast, ok := backend.(interface{ WiringStores() wiring.Stores }); ok {
		stores = fast.WiringStores()
	} else {
		stores, err = bridgeExternalStorage(backend, clk, spi.ProductionMode(cfg.IsProduction()), roles, sandboxEnabled)
		if err != nil {
			_ = backend.Close()
			return nil, nil, err
		}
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
	blobFactory, ok := reg.BlobFactory(cfg.Strategies.Blob.Provider)
	if !ok {
		return nil, nil, nil, fmt.Errorf("unknown strategies.blob provider %q", cfg.Strategies.Blob.Provider)
	}
	st, err := blobFactory(ctx, cfg.Strategies.Blob.Config.AsRawConfig(), spiblob.BuildOptions{
		Production: spi.ProductionMode(cfg.IsProduction()),
		Logger:     logger,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("strategies.blob %q: %w", cfg.Strategies.Blob.Provider, err)
	}
	blobs := adaptSPIBlobStore(st)

	var (
		provider sandbox.Provider
		sbxDesc  []any
	)
	if cfg.Strategies.Sandbox.Provider != "" && cfg.Strategies.Sandbox.Provider != "none" && (roles[spi.RoleSandbox] || roles[spi.RoleJanitor]) {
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
