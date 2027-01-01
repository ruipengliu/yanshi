package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	spistorage "github.com/ruipengliu/yanshi/spi/storage"
)

type storageRuntime struct {
	backend spistorage.Backend
	wiring.Stores
}

// storesFromBackend assembles wiring.Stores uniformly from spistorage.Backend
// without any built-in privilege backdoors. Both built-in (memory, postgres)
// and third-party drivers execute the exact same assembly path.
func storesFromBackend(backend spistorage.Backend, clk clock.Clock, prod spi.ProductionMode, roles map[spi.Role]bool) (wiring.Stores, error) {
	if backend == nil {
		return wiring.Stores{}, errors.New("server: storage backend is nil")
	}
	if clk == nil {
		clk = clock.Real{}
	}
	core := backend.CoreStores()
	if err := core.ValidateForRoles(prod, roles); err != nil {
		return wiring.Stores{}, fmt.Errorf("server: storage backend: %w", err)
	}
	ledger, coord := core.Ledger(), core.Coordination()
	projection, history, delivery := core.Projection(), core.History(), core.Delivery()
	return wiring.Stores{
		EventBus:         backend.EventBus(),
		IsUnavailable:    backend.IsUnavailable,
		SessionTx:        ledger.SessionTx,
		Log:              ledger.Log,
		Waking:           ledger.Waking,
		Queue:            coord.Queue,
		Deletions:        ledger.Deletions,
		Outbox:           delivery.Outbox,
		Effects:          effect.NewLedger(ledger.Effects, clk, ledger.Deletions),
		ProposalReceipts: effect.NewProposals(ledger.Proposals, clk, ledger.Deletions),
		Index:            projection.Index,
		ArtifactMeta:     history.ArtifactMeta,
		Dir:              delivery.Nodes,
		Inbox:            delivery.Inbox,
		Snapshots:        projection.Snapshots,
		InputAcceptances: projection.InputIndex,
		Interactions:     projection.Interactions,
		JanitorQueue:     coord.JanitorQueue,
		Archives:         history.Archives,
	}, nil
}

func openRuntimeStorage(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, clk clock.Clock, logger *slog.Logger) (*storageRuntime, func(), error) {
	provider, ok := reg.StorageProvider(cfg.Strategies.Storage.Provider)
	if !ok {
		return nil, nil, fmt.Errorf("unknown strategies.storage provider %q", cfg.Strategies.Storage.Provider)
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
		Logger:     logger,
		Now:        nowFn,
		EventBus:   customBus,
		Production: spi.ProductionMode(cfg.IsProduction()),
	})
	if err != nil {
		closeCustomBus(customBus)
		return nil, nil, err
	}
	stores, err := storesFromBackend(backend, clk, spi.ProductionMode(cfg.IsProduction()), roles)
	if err != nil {
		if backend != nil {
			_ = backend.Close()
		}
		closeCustomBus(customBus)
		return nil, nil, err
	}
	if customBus != nil {
		stores.EventBus = customBus
	}
	rt := &storageRuntime{
		backend: backend,
		Stores:  stores,
	}
	cleanup := func() {
		_ = backend.Close()
		closeCustomBus(customBus)
	}
	return rt, cleanup, nil
}

func closeCustomBus(bus eventbus.Bus) {
	if bus == nil {
		return
	}
	if c, ok := bus.(io.Closer); ok {
		_ = c.Close()
		return
	}
	if c, ok := bus.(spi.Closer); ok {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = c.Close(cctx)
	}
}

func openArtifacts(ctx context.Context, reg *Registry, cfg *Config, logger *slog.Logger) (artifact.BlobStore, error) {
	blobFactory, ok := reg.BlobFactory(cfg.Strategies.Blob.Provider)
	if !ok {
		return nil, fmt.Errorf("unknown strategies.blob provider %q", cfg.Strategies.Blob.Provider)
	}
	st, err := blobFactory(ctx, cfg.Strategies.Blob.Config.AsRawConfig(), spiblob.BuildOptions{
		Production: spi.ProductionMode(cfg.IsProduction()),
		Logger:     logger,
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

func (r *readiness) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if r.serving != nil && !r.serving() {
		http.Error(w, "not accepting work", http.StatusServiceUnavailable)
		return
	}
	if err := r.check(req.Context()); err != nil {
		http.Error(w, safeReadinessMessage(err), http.StatusServiceUnavailable)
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
