package builtins

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// PostgresStorageProvider implements spi/storage.Provider for single-instance
// PostgreSQL deployments, including migrations and outbox epoch rotation.
type PostgresStorageProvider struct{}

var (
	_ storage.Provider  = PostgresStorageProvider{}
	_ storage.Diagnoser = PostgresStorageProvider{}
)

func decodePGConfig(raw spi.RawConfig) (PostgresStorageConfig, error) {
	var cfg PostgresStorageConfig
	if err := raw.Decode(&cfg); err != nil {
		return PostgresStorageConfig{}, err
	}
	if cfg.NotifyShards <= 0 {
		cfg.NotifyShards = 1
	}
	return cfg, nil
}

func (c PostgresStorageConfig) explicitDSN() string {
	return cmp.Or(strings.TrimSpace(c.DSN), strings.TrimSpace(os.Getenv("YANSHI_PG_DSN")))
}

func (c PostgresStorageConfig) effectiveDSN(prod spi.ProductionMode) (string, error) {
	if dsn := c.explicitDSN(); dsn != "" {
		return dsn, nil
	}
	if bool(prod) {
		return "", errors.New("production postgres storage requires dsn in config or YANSHI_PG_DSN")
	}
	return DevPGDSN, nil
}

func (c PostgresStorageConfig) effectiveListenDSN() string {
	return cmp.Or(strings.TrimSpace(c.ListenDSN), strings.TrimSpace(os.Getenv("YANSHI_PG_LISTEN_DSN")))
}

func (c PostgresStorageConfig) effectiveDirectDSN(prod spi.ProductionMode) (string, error) {
	if dsn := cmp.Or(c.effectiveListenDSN(), c.explicitDSN()); dsn != "" {
		return dsn, nil
	}
	if bool(prod) {
		return "", errors.New("production postgres storage requires dsn in config or YANSHI_PG_DSN")
	}
	return DevPGDSN, nil
}

func (PostgresStorageProvider) Open(ctx context.Context, raw spi.RawConfig, opts storage.OpenOptions) (storage.Backend, error) {
	pgCfg, err := decodePGConfig(raw)
	if err != nil {
		return nil, err
	}
	dsn, err := pgCfg.effectiveDSN(opts.Production)
	if err != nil {
		return nil, err
	}
	migrateOnStart := true
	if pgCfg.MigrateOnStart != nil {
		migrateOnStart = *pgCfg.MigrateOnStart
	}
	clk := clockFromOpenOptions(opts)
	return openSinglePostgres(ctx, dsn, pgCfg.effectiveListenDSN(), pgCfg.NotifyShards, migrateOnStart, clk, opts.Logger, opts.EventBus)
}

func (PostgresStorageProvider) Migrate(ctx context.Context, raw spi.RawConfig, opts storage.OpenOptions, out io.Writer) error {
	pgCfg, err := decodePGConfig(raw)
	if err != nil {
		return err
	}
	dsn, err := pgCfg.effectiveDirectDSN(opts.Production)
	if err != nil {
		return err
	}
	pool, err := pg.OpenDirect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()
	pending, err := pg.Pending(ctx, pool)
	if err != nil {
		return err
	}
	if err := pg.Migrate(ctx, pool); err != nil {
		return err
	}
	if out != nil {
		_, _ = fmt.Fprintf(out, "applied %d migration(s)\n", len(pending))
	}
	return nil
}

func (PostgresStorageProvider) RotateOutboxEpoch(ctx context.Context, raw spi.RawConfig, _ storage.OpenOptions, out io.Writer) error {
	pgCfg, err := decodePGConfig(raw)
	if err != nil {
		return err
	}
	dsn := cmp.Or(strings.TrimSpace(pgCfg.ListenDSN), strings.TrimSpace(pgCfg.DSN), strings.TrimSpace(os.Getenv("YANSHI_PG_LISTEN_DSN")), strings.TrimSpace(os.Getenv("YANSHI_PG_DSN")))
	if dsn == "" {
		return errors.New("outbox rotate-epoch requires postgres dsn in config or YANSHI_PG_DSN")
	}
	pool, err := pg.OpenDirect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()
	if err := (pgoutbox.Store{Pool: pool}).RotateEpoch(ctx); err != nil {
		return fmt.Errorf("rotate outbox epoch: %w", err)
	}
	if out != nil {
		_, err = fmt.Fprintln(out, "outbox epoch rotated")
		return err
	}
	return nil
}

// Diagnose executes non-destructive, zero-PII PostgreSQL readiness diagnostics for `yanshi doctor`.
func (PostgresStorageProvider) Diagnose(ctx context.Context, raw spi.RawConfig, opts storage.OpenOptions) []storage.DiagnosticItem {
	pgCfg, err := decodePGConfig(raw)
	if err != nil {
		return []storage.DiagnosticItem{{
			Name:    "storage.postgres.config",
			Status:  storage.DiagnosticFail,
			Summary: "invalid postgres storage configuration",
		}}
	}
	dsn, err := pgCfg.effectiveDSN(opts.Production)
	if err != nil {
		return []storage.DiagnosticItem{{
			Name:    "storage.postgres.config",
			Status:  storage.DiagnosticFail,
			Summary: err.Error(),
			Hint:    "set strategies.storage.config.dsn or YANSHI_PG_DSN",
		}}
	}
	pool, err := pg.Open(ctx, dsn, "")
	if err != nil {
		return []storage.DiagnosticItem{{
			Name:    "storage.postgres.connect",
			Status:  storage.DiagnosticFail,
			Summary: err.Error(),
			Hint:    "verify PostgreSQL primary reachability and fsync/full_page_writes/synchronous_commit settings",
		}}
	}
	defer pool.Close()

	items := []storage.DiagnosticItem{{
		Name:    "storage.postgres.connect",
		Status:  storage.DiagnosticPass,
		Summary: "connected to writable primary with WAL durability checks passed",
	}}

	direct := pool
	if listenDSN := pgCfg.effectiveListenDSN(); listenDSN != "" && listenDSN != dsn {
		direct, err = pg.OpenDirect(ctx, listenDSN)
		if err != nil {
			items = append(items, storage.DiagnosticItem{
				Name:    "storage.postgres.notify_pools",
				Status:  storage.DiagnosticFail,
				Summary: err.Error(),
				Hint:    "verify listen_dsn / YANSHI_PG_LISTEN_DSN reaches the same writable primary",
			})
			direct = nil
		} else {
			defer direct.Close()
		}
	}
	if direct != nil {
		if err := pg.CheckNotificationPools(ctx, pool, direct); err != nil {
			items = append(items, storage.DiagnosticItem{
				Name:    "storage.postgres.notify_pools",
				Status:  storage.DiagnosticFail,
				Summary: err.Error(),
				Hint:    "ensure SQL and LISTEN connections target the same writable database and schema",
			})
		} else {
			items = append(items, storage.DiagnosticItem{
				Name:    "storage.postgres.notify_pools",
				Status:  storage.DiagnosticPass,
				Summary: "SQL and notification pools verified on identical writable schema",
			})
		}
	}

	pending, err := pg.Pending(ctx, pool)
	if err != nil {
		items = append(items, storage.DiagnosticItem{
			Name:    "storage.postgres.migrations",
			Status:  storage.DiagnosticFail,
			Summary: err.Error(),
			Hint:    "verify schema_migrations consistency before serving traffic",
		})
		return items
	}
	if len(pending) > 0 {
		items = append(items, storage.DiagnosticItem{
			Name:    "storage.postgres.migrations",
			Status:  storage.DiagnosticFail,
			Summary: fmt.Sprintf("%d pending migration(s)", len(pending)),
			Hint:    "run: yanshi migrate -config <path>",
		})
		return items
	}
	items = append(items, storage.DiagnosticItem{
		Name:    "storage.postgres.migrations",
		Status:  storage.DiagnosticPass,
		Summary: "schema migrations up to date",
	})

	if st, err := pglog.New(pool, nil).ArchiveObjectStats(ctx); err != nil {
		items = append(items, storage.DiagnosticItem{
			Name:    "storage.postgres.archive_objects",
			Status:  storage.DiagnosticWarn,
			Summary: "unable to query sealed archive object ledger",
		})
	} else {
		item := storage.DiagnosticItem{
			Name:    "storage.postgres.archive_objects",
			Status:  storage.DiagnosticPass,
			Summary: fmt.Sprintf("staging=%d active=%d obsolete=%d", st.Staging, st.Active, st.Obsolete),
		}
		if st.Obsolete > 0 {
			item.Status = storage.DiagnosticWarn
			item.Hint = "ensure janitor role is running to reclaim obsolete archive blobs"
		}
		items = append(items, item)
	}

	if st, err := (pgoutbox.Store{Pool: pool}).Stats(ctx); err != nil {
		items = append(items, storage.DiagnosticItem{
			Name:    "storage.postgres.outbox",
			Status:  storage.DiagnosticWarn,
			Summary: "unable to query outbox watermark stats",
		})
	} else {
		item := storage.DiagnosticItem{
			Name:    "storage.postgres.outbox",
			Status:  storage.DiagnosticPass,
			Summary: fmt.Sprintf("retained_rows=%d watermark_lag=%d oldest_tx=%s", st.Rows, st.WatermarkLag, st.OldestTransaction.Round(time.Second)),
		}
		if st.OldestTransaction > 5*time.Minute {
			item.Status = storage.DiagnosticWarn
			item.Hint = "long-running PostgreSQL transaction is holding back outbox watermark"
		}
		items = append(items, item)
	}
	return items
}

type postgresBackend struct {
	stores   wiring.Stores
	clk      clock.Clock
	pool     *pgxpool.Pool
	notifier *pg.Notifier
	logger   *slog.Logger
	closeFn  func()

	healthMu sync.Mutex
	migrated time.Time
}

func (b *postgresBackend) Close() error {
	if b.closeFn != nil {
		b.closeFn()
	}
	return nil
}

func (b *postgresBackend) Health() storage.HealthChecker  { return b }
func (b *postgresBackend) EventBus() eventbus.Bus         { return b.stores.EventBus }
func (b *postgresBackend) IsUnavailable(err error) bool   { return pg.IsUnavailable(err) }
func (b *postgresBackend) CoreStores() storage.CoreStores { return b.stores.CoreStores() }

func (b *postgresBackend) CheckHealth(ctx context.Context, _ map[spi.Role]bool) storage.HealthReport {
	if b.pool == nil {
		return storage.HealthReport{Ready: true}
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := b.pool.Ping(probeCtx); err != nil {
		if b.logger != nil {
			b.logger.Warn("postgres health check failed", "err_code", "storage_unavailable")
		}
		return storage.HealthReport{Ready: false, Err: spi.NewError("storage_unavailable", "storage backend unreachable", nil)}
	}
	if b.notifier != nil && !b.notifier.Ready() {
		return storage.HealthReport{Ready: false, Err: spi.NewError("storage_listener_not_ready", "notification listener not connected", nil)}
	}
	b.healthMu.Lock()
	defer b.healthMu.Unlock()
	if time.Since(b.migrated) < time.Minute {
		return storage.HealthReport{Ready: true}
	}
	pending, err := pg.Pending(probeCtx, b.pool)
	if err != nil {
		if b.logger != nil {
			b.logger.Warn("postgres migration check failed", "err_code", "storage_migrations_check_failed")
		}
		return storage.HealthReport{Ready: false, Err: spi.NewError("storage_migrations_check_failed", "migration status unavailable", nil)}
	}
	if len(pending) > 0 {
		return storage.HealthReport{Ready: false, Err: spi.NewError("storage_migrations_pending", "database migrations pending", nil)}
	}
	b.migrated = time.Now()
	return storage.HealthReport{Ready: true}
}

func openSinglePostgres(ctx context.Context, dsn, listenDSN string, notifyShards int, migrate bool, clk clock.Clock, logger *slog.Logger, customBus eventbus.Bus) (*postgresBackend, error) {
	pool, err := pg.Open(ctx, dsn, "")
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	direct := pool
	if listenDSN != "" && listenDSN != dsn {
		if direct, err = pg.OpenDirect(ctx, listenDSN); err != nil {
			pool.Close()
			return nil, fmt.Errorf("connect postgres (listen): %w", err)
		}
	}
	closeAll := func() {
		pool.Close()
		if direct != pool {
			direct.Close()
		}
	}
	if err := pg.CheckNotificationPools(ctx, pool, direct); err != nil {
		closeAll()
		return nil, fmt.Errorf("check postgres connections: %w", err)
	}
	if err := migrateOrCheckPG(ctx, direct, migrate); err != nil {
		closeAll()
		return nil, err
	}
	unregisterPool := metrics.RegisterPool(func() (int32, int32, int32, int64, int64, time.Duration) {
		s := pool.Stat()
		return s.AcquiredConns(), s.TotalConns(), s.MaxConns(), s.AcquireCount(), s.EmptyAcquireCount(), s.AcquireDuration()
	})
	n := pg.NewNotifier(direct, logger).WithShards(notifyShards).WithAuthority(pool)
	nctx, cancel := context.WithCancel(ctx)
	notifierDone := make(chan struct{})
	go func() {
		defer close(notifierDone)
		n.Run(nctx)
	}()
	stores := pgwiring.Postgres(pool, n, clk)
	if customBus != nil {
		stores.EventBus = customBus
	}
	return &postgresBackend{
		stores:   stores,
		clk:      clk,
		pool:     pool,
		notifier: n,
		logger:   logger,
		closeFn: func() {
			cancel()
			unregisterPool()
			<-notifierDone
			closeAll()
		},
	}, nil
}

func migrateOrCheckPG(ctx context.Context, pool *pgxpool.Pool, migrate bool) error {
	if migrate {
		if err := pg.Migrate(ctx, pool); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		return nil
	}
	pending, err := pg.Pending(ctx, pool)
	if err != nil {
		return fmt.Errorf("check migrations: %w", err)
	}
	if len(pending) > 0 {
		return fmt.Errorf("database is missing migrations %v: run yanshi migrate first", pending)
	}
	return nil
}
