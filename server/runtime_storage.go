package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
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

// storesFromBackend assembles wiring.Stores directly from spistorage.Backend.
// All core stores share identical Go types with internal/kernel/* via type
// aliases, eliminating intermediate translation bridges.
func storesFromBackend(backend spistorage.Backend, clk clock.Clock, prod spi.ProductionMode, roles map[spi.Role]bool) (wiring.Stores, error) {
	if backend == nil {
		return wiring.Stores{}, errors.New("server: storage backend is nil")
	}
	if clk == nil {
		clk = clock.Real{}
	}
	core := backend.CoreStores()
	for _, req := range []struct {
		name string
		ok   bool
	}{
		{"Log", core.Log != nil},
		{"Waking", core.Waking != nil},
		{"Queue", core.Queue != nil},
		{"Deletions", core.Deletions != nil},
		{"Outbox", core.Outbox != nil},
		{"Effects", core.Effects != nil},
		{"SessionTx", core.SessionTx != nil},
		{"Index", core.Index != nil},
		{"ArtifactMeta", core.ArtifactMeta != nil},
	} {
		if !req.ok {
			return wiring.Stores{}, fmt.Errorf("server: storage backend missing required CoreStores.%s (silent in-memory fallback is disabled)", req.name)
		}
	}

	stores := wiring.Stores{
		EventBus:         backend.EventBus(),
		IsUnavailable:    backend.IsUnavailable,
		Log:              core.Log,
		Waking:           core.Waking,
		Queue:            core.Queue,
		Deletions:        core.Deletions,
		Outbox:           core.Outbox,
		Index:            core.Index,
		ArtifactMeta:     core.ArtifactMeta,
		Snapshots:        core.Snapshots,
		InputAcceptances: core.InputIndex,
		Interactions:     core.Interactions,
		JanitorQueue:     core.JanitorQueue,
	}

	// Built-in backends (memory, postgres) expose native typed effect ledgers,
	// single-session transactions, node directory/inbox, and event watchers.
	if native, ok := backend.(interface{ NativeStores() wiring.Stores }); ok {
		n := native.NativeStores()
		stores.Effects = n.Effects
		stores.ProposalReceipts = n.ProposalReceipts
		stores.ExecutionTx = n.ExecutionTx
		stores.ExecutionTxFactory = n.ExecutionTxFactory
		stores.WatchSessionEvents = n.WatchSessionEvents
		stores.AuthorityWatch = n.AuthorityWatch
		stores.Dir = n.Dir
		stores.Inbox = n.Inbox
		return stores, nil
	}

	effLedger, hasEffLedger := core.Effects.(spistorage.EffectLedgerStore)
	if bool(prod) {
		if !hasEffLedger {
			return wiring.Stores{}, errors.New("server: production storage backend CoreStores.Effects must implement spi/storage.EffectLedgerStore")
		}
		if core.InputIndex == nil {
			return wiring.Stores{}, errors.New("server: production storage backend missing CoreStores.InputIndex required for idempotent input submission")
		}
		if core.Interactions == nil {
			return wiring.Stores{}, errors.New("server: production storage backend missing CoreStores.Interactions required for interaction responses")
		}
		if roles[spi.RoleJanitor] && core.JanitorQueue == nil {
			return wiring.Stores{}, errors.New("server: production storage backend missing CoreStores.JanitorQueue required by janitor role")
		}
	}

	if hasEffLedger {
		stores.Effects = effect.NewLedger(effect.NewBlobBackend(effLedger), clk, core.Deletions)
		stores.ProposalReceipts = effect.NewProposals(effect.NewBlobProposals(core.Effects, effLedger), clk, core.Deletions)
	} else {
		stores.ProposalReceipts = effect.NewProposals(effect.NewBlobProposals(core.Effects, nil), clk, core.Deletions)
	}

	stores.ExecutionTxFactory = func(sessBase *session.Store) service.ExecutionTransaction {
		return func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
			return core.SessionTx.RunSessionTx(ctx, scope, func(txCtx context.Context, tx spistorage.TxStores) error {
				st := *sessBase.TransactionView()
				if tx.Log != nil {
					st.Log = tx.Log
				} else {
					st.Log = stores.Log
				}
				if tx.Waking != nil {
					st.Waking = tx.Waking
				} else {
					st.Waking = stores.Waking
				}
				txDel := stores.Deletions
				if tx.Deletions != nil {
					txDel = tx.Deletions
				}
				st.Deletions = txDel
				if sessBase.Snapshots != nil {
					st.Snapshots = stores.Snapshots
				} else {
					st.Snapshots = nil
				}
				txEffects := stores.Effects
				txProposals := stores.ProposalReceipts
				if tx.Effects != nil {
					if txLedger, ok := tx.Effects.(spistorage.EffectLedgerStore); ok {
						txEffects = effect.NewLedger(effect.NewBlobBackend(txLedger), clk, txDel)
						txProposals = effect.NewProposals(effect.NewBlobProposals(tx.Effects, txLedger), clk, txDel)
					} else {
						txProposals = effect.NewProposals(effect.NewBlobProposals(tx.Effects, nil), clk, txDel)
					}
				}
				txInteractions := stores.Interactions
				if tx.Interactions != nil {
					txInteractions = tx.Interactions
				}
				exec := service.ExecutionStores{
					Store:        &st,
					Proposals:    txProposals,
					Effects:      txEffects,
					Interactions: txInteractions,
				}
				if err := fn(txCtx, exec); err != nil {
					return err
				}
				return wiring.CheckTombstone(txCtx, txDel, scope.SessionID)
			})
		}
	}
	return stores, nil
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
		Logger:   logger,
		Now:      nowFn,
		EventBus: customBus,
	})
	if err != nil {
		return nil, nil, err
	}
	stores, err := storesFromBackend(backend, clk, spi.ProductionMode(cfg.IsProduction()), roles)
	if err != nil {
		_ = backend.Close()
		return nil, nil, err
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
	return adaptSPIBlobStore(st), nil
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
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}
