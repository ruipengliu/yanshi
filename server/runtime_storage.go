package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
	spistorage "github.com/ruipengliu/yanshi/spi/storage"
)

type storageRuntime struct {
	backend spistorage.Backend
	stores  spistorage.CoreStores
}

// storesFromBackend validates spistorage.CoreStores uniformly from
// spistorage.Backend without any built-in privilege backdoors.
func storesFromBackend(backend spistorage.Backend, prod spi.ProductionMode, roles map[spi.Role]bool) (spistorage.CoreStores, error) {
	if backend == nil {
		return spistorage.CoreStores{}, errors.New("server: storage backend is nil")
	}
	core := backend.CoreStores()
	if err := core.ValidateForRoles(prod, roles); err != nil {
		return spistorage.CoreStores{}, fmt.Errorf("server: storage backend: %w", err)
	}
	return core, nil
}

func openRuntimeStorage(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, clk clock.Clock, secretsStore spisecrets.SecretStore, logger *slog.Logger) (*storageRuntime, func(), error) {
	provider, ok := Storage.Lookup(reg, cfg.Strategies.Storage.Provider)
	if !ok {
		return nil, nil, fmt.Errorf("unknown strategies.storage provider %q", cfg.Strategies.Storage.Provider)
	}
	var customBus eventbus.Bus
	ebName := strings.TrimSpace(cfg.Strategies.EventBus.Provider)
	if ebName == "" {
		if meta, ok := reg.Strategy(DomainStorage, cfg.Strategies.Storage.Provider); ok {
			ebName = meta.DefaultEventBus
		}
	}
	if ebName != "" {
		ebFactory, ok := EventBus.Lookup(reg, ebName)
		if !ok {
			return nil, nil, fmt.Errorf("unknown strategies.eventbus provider %q", ebName)
		}
		bus, err := ebFactory(ctx, cfg.Strategies.EventBus.Config.AsRawConfig(), eventbus.OpenOptions{Logger: logger})
		if err != nil {
			return nil, nil, fmt.Errorf("open strategies.eventbus %q: %w", ebName, err)
		}
		customBus = bus
	}
	var nowFn func() time.Time
	if clk != nil {
		nowFn = clk.Now
	}
	backend, err := provider.Open(ctx, cfg.Strategies.Storage.Config.AsRawConfig(), spistorage.OpenOptions{
		Logger:     logger,
		Now:        nowFn,
		EventBus:   customBus,
		Secrets:    secretsStore,
		Production: spi.ProductionMode(cfg.IsProduction()),
	})
	if err != nil {
		closeCustomBus(customBus)
		return nil, nil, err
	}
	stores, err := storesFromBackend(backend, spi.ProductionMode(cfg.IsProduction()), roles)
	if err != nil {
		closeStorageBackend(backend)
		closeCustomBus(customBus)
		return nil, nil, err
	}
	if customBus != nil {
		stores.EventBus = customBus
	}
	rt := &storageRuntime{
		backend: backend,
		stores:  stores,
	}
	cleanup := func() {
		closeStorageBackend(backend)
		closeCustomBus(customBus)
	}
	return rt, cleanup, nil
}

func closeStorageBackend(backend spistorage.Backend) {
	if backend == nil {
		return
	}
	cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = backend.Close(cctx)
}

func closeCustomBus(bus eventbus.Bus) {
	if bus == nil {
		return
	}
	if c, ok := bus.(spi.Closer); ok {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = c.Close(cctx)
		return
	}
	if c, ok := bus.(io.Closer); ok {
		_ = c.Close()
	}
}

func openArtifacts(ctx context.Context, reg *Registry, cfg *Config, secretsStore spisecrets.SecretStore, logger *slog.Logger) (artifact.BlobStore, error) {
	blobFactory, ok := Blob.Lookup(reg, cfg.Strategies.Blob.Provider)
	if !ok {
		return nil, fmt.Errorf("unknown strategies.blob provider %q", cfg.Strategies.Blob.Provider)
	}
	st, err := blobFactory(ctx, cfg.Strategies.Blob.Config.AsRawConfig(), spiblob.BuildOptions{
		Production: spi.ProductionMode(cfg.IsProduction()),
		Logger:     logger,
		Secrets:    secretsStore,
	})
	if err != nil {
		return nil, fmt.Errorf("strategies.blob %q: %w", cfg.Strategies.Blob.Provider, err)
	}
	return st, nil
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

func writeReadinessUnavailable(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusServiceUnavailable)
	_ = json.NewEncoder(w).Encode(struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}{
		Error: msg,
		Code:  "unavailable",
	})
}

func (r *readiness) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if r.serving != nil && !r.serving() {
		writeReadinessUnavailable(w, "not accepting work")
		return
	}
	if err := r.check(req.Context()); err != nil {
		writeReadinessUnavailable(w, safeReadinessMessage(err))
		return
	}
	w.WriteHeader(http.StatusOK)
}

func safeReadinessMessage(err error) string {
	var spiErr *spi.Error
	if errors.As(err, &spiErr) && spiErr != nil {
		if spiErr.Message != "" {
			return spiErr.Message
		}
		if spiErr.Code != "" {
			return spiErr.Code
		}
	}
	return "not ready"
}
