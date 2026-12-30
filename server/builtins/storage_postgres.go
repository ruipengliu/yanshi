package builtins

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/reshard"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	pgShardProbeInterval    = time.Second
	pgShardMetadataInterval = time.Minute
)

// PostgresStorageProvider implements spi/storage.Provider for single-instance
// and sharded PostgreSQL deployments, including migrations, outbox epoch
// rotation, online slot resharding, and isolated A2A claim storage.
type PostgresStorageProvider struct{}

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

func (c PostgresStorageConfig) effectiveDSN() string {
	if s := strings.TrimSpace(c.DSN); s != "" {
		return s
	}
	return cli.EnvOr("YANSHI_PG_DSN", DevPGDSN)
}

func (c PostgresStorageConfig) effectiveListenDSN() string {
	if s := strings.TrimSpace(c.ListenDSN); s != "" {
		return s
	}
	return os.Getenv("YANSHI_PG_LISTEN_DSN")
}

func (c PostgresStorageConfig) effectiveDirectDSN() string {
	if s := strings.TrimSpace(c.ListenDSN); s != "" {
		return s
	}
	if s := strings.TrimSpace(c.DSN); s != "" {
		return s
	}
	return cli.EnvOr("YANSHI_PG_LISTEN_DSN", cli.EnvOr("YANSHI_PG_DSN", DevPGDSN))
}

func (PostgresStorageProvider) Open(ctx context.Context, raw spi.RawConfig, opts storage.OpenOptions) (storage.Backend, error) {
	pgCfg, err := decodePGConfig(raw)
	if err != nil {
		return nil, err
	}
	migrateOnStart := true
	if pgCfg.MigrateOnStart != nil {
		migrateOnStart = *pgCfg.MigrateOnStart
	}
	clk := clockFromOpenOptions(opts)
	if len(opts.ShardsConfig) > 0 {
		return openShardedPostgres(ctx, opts.ShardsConfig, pgCfg.NotifyShards, migrateOnStart, clk, opts.Logger)
	}
	return openSinglePostgres(ctx, pgCfg.effectiveDSN(), pgCfg.effectiveListenDSN(), pgCfg.NotifyShards, migrateOnStart, clk, opts.Logger)
}

func (PostgresStorageProvider) Migrate(ctx context.Context, raw spi.RawConfig, opts storage.OpenOptions, out io.Writer) error {
	if len(opts.ShardsConfig) > 0 {
		return migrateShardsBytes(ctx, opts.ShardsConfig, out)
	}
	pgCfg, err := decodePGConfig(raw)
	if err != nil {
		return err
	}
	pool, err := pg.OpenDirect(ctx, pgCfg.effectiveDirectDSN())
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

func (PostgresStorageProvider) RotateOutboxEpoch(ctx context.Context, raw spi.RawConfig, opts storage.OpenOptions, out io.Writer) error {
	if len(opts.ShardsConfig) > 0 {
		scfg, locator, err := wiring.ParseShardConfig(opts.ShardsConfig)
		if err != nil {
			return err
		}
		byID := make(map[int]wiring.ShardDatabase, len(scfg.Databases))
		for _, db := range scfg.Databases {
			byID[db.ID] = db
		}
		for _, id := range locator.Shards() {
			pool, err := pg.OpenDirect(ctx, byID[id].DirectDSN)
			if err != nil {
				return fmt.Errorf("shard %d connect postgres: %w", id, err)
			}
			err = (pgoutbox.Store{Shard: id, Pool: pool}).RotateEpoch(ctx)
			pool.Close()
			if err != nil {
				return fmt.Errorf("shard %d rotate outbox epoch: %w", id, err)
			}
			if out != nil {
				if _, err := fmt.Fprintf(out, "shard %d outbox epoch rotated\n", id); err != nil {
					return err
				}
			}
		}
		return nil
	}
	pgCfg, err := decodePGConfig(raw)
	if err != nil {
		return err
	}
	dsn := strings.TrimSpace(pgCfg.ListenDSN)
	if dsn == "" {
		dsn = strings.TrimSpace(pgCfg.DSN)
	}
	if dsn == "" {
		dsn = cli.EnvOr("YANSHI_PG_LISTEN_DSN", os.Getenv("YANSHI_PG_DSN"))
	}
	if dsn == "" {
		return errors.New("outbox rotate-epoch requires postgres dsn or sources.shards in config")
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

func (PostgresStorageProvider) Reshard(_ context.Context, _ spi.RawConfig, opts storage.OpenOptions) (storage.Resharder, error) {
	byID := map[int]string{}
	if len(opts.ShardsConfig) > 0 {
		scfg, _, err := wiring.ParseShardConfig(opts.ShardsConfig)
		if err != nil {
			return nil, err
		}
		for _, db := range scfg.Databases {
			byID[db.ID] = db.DirectDSN
		}
	}
	return pgResharder{shardDirectDSNs: byID}, nil
}

func (PostgresStorageProvider) OpenClaimStore(ctx context.Context, _ spi.RawConfig, opts storage.ClaimStoreOptions) (storage.ClaimStore, error) {
	dsn := strings.TrimSpace(opts.Target)
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("YANSHI_A2A_DSN"))
	}
	if dsn == "" {
		return nil, errors.New("A2A requires its own YANSHI_A2A_DSN")
	}
	pgStore, err := a2a.OpenPG(ctx, dsn)
	if err != nil {
		return nil, errors.New("open A2A private store")
	}
	return a2a.AsSPIClaimStore(pgStore, pgStore.Close), nil
}

type pgResharder struct {
	shardDirectDSNs map[int]string
}

func (r pgResharder) resolveTarget(explicit string, shardID int) string {
	if strings.TrimSpace(explicit) != "" {
		return explicit
	}
	if shardID >= 0 {
		return r.shardDirectDSNs[shardID]
	}
	return ""
}

func (r pgResharder) MoveSlots(ctx context.Context, req storage.MoveSlotsRequest) (*storage.MoveSlotsReport, error) {
	fromDSN := r.resolveTarget(req.FromTarget, req.FromShard)
	toDSN := r.resolveTarget(req.ToTarget, req.ToShard)
	targetShard := req.TargetShard
	if targetShard < 0 && req.ToShard >= 0 {
		targetShard = req.ToShard
	}
	if fromDSN == "" || toDSN == "" || len(req.Slots) == 0 || targetShard < 0 || req.Generation < 0 {
		return nil, errors.New("reshard requires -from-dsn/-from-shard, -to-dsn/-to-shard, -slots, a non-negative -target-shard and generation")
	}
	src, err := pg.OpenDirect(ctx, fromDSN)
	if err != nil {
		return nil, fmt.Errorf("connect source: %w", err)
	}
	defer src.Close()
	dst, err := pg.OpenDirect(ctx, toDSN)
	if err != nil {
		return nil, fmt.Errorf("connect target: %w", err)
	}
	defer dst.Close()
	sourceID, _, err := pg.DatabaseIdentity(ctx, src)
	if err != nil {
		return nil, fmt.Errorf("source identity: %w", err)
	}
	targetID, _, err := pg.DatabaseIdentity(ctx, dst)
	if err != nil {
		return nil, fmt.Errorf("destination identity: %w", err)
	}
	if sourceID.Instance == targetID.Instance || sourceID.Shard == targetID.Shard || targetID.Shard != targetShard {
		return nil, errors.New("reshard requires distinct initialized shards and a matching -target-shard")
	}
	rep, err := reshard.MoveSlots(ctx, src, dst, req.Slots, reshard.Options{
		TargetShard:         targetShard,
		RequireEmpty:        true,
		Generation:          req.Generation,
		DrainTimeout:        req.DrainTimeout,
		AbortOnDrainTimeout: req.AbortOnDrainTimeout,
		PreCopy:             req.PreCopy,
		PurgeSource:         req.PurgeSource,
		DryRun:              req.DryRun,
	})
	if err != nil {
		return nil, err
	}
	return &storage.MoveSlotsReport{
		MoveID:      rep.MoveID,
		SourceShard: sourceID.Shard,
		TargetShard: targetID.Shard,
		Slots:       req.Slots,
		Generation:  req.Generation,
		DryRun:      req.DryRun,
		PreCopied:   req.PreCopy,
		Purged:      req.PurgeSource,
		Details:     rep,
	}, nil
}

func (r pgResharder) PurgeFenced(ctx context.Context, req storage.PurgeFencedRequest) (*storage.PurgeFencedReport, error) {
	fromDSN := r.resolveTarget(req.FromTarget, req.FromShard)
	toDSN := r.resolveTarget(req.ToTarget, req.ToShard)
	if fromDSN == "" || len(req.Slots) == 0 || req.MinGeneration < 0 {
		return nil, errors.New("reshard purge-fenced requires -from-dsn/-from-shard, -slots and a non-negative -min-generation")
	}
	src, err := pg.OpenDirect(ctx, fromDSN)
	if err != nil {
		return nil, fmt.Errorf("connect source: %w", err)
	}
	defer src.Close()
	opts := reshard.PurgeOptions{
		ExpectedMoveID: req.ExpectedMoveID,
		MinGeneration:  req.MinGeneration,
		LockTimeout:    req.LockTimeout,
		DryRun:         req.DryRun,
	}
	sourceID, _, _ := pg.DatabaseIdentity(ctx, src)
	if toDSN != "" {
		dst, err := pg.OpenDirect(ctx, toDSN)
		if err != nil {
			return nil, fmt.Errorf("connect destination: %w", err)
		}
		defer dst.Close()
		srcID, _, err := pg.DatabaseIdentity(ctx, src)
		if err != nil {
			return nil, fmt.Errorf("source identity: %w", err)
		}
		dstID, _, err := pg.DatabaseIdentity(ctx, dst)
		if err != nil {
			return nil, fmt.Errorf("destination identity: %w", err)
		}
		if srcID.Instance == dstID.Instance || srcID.Shard == dstID.Shard {
			return nil, errors.New("reshard purge-fenced requires distinct initialized shards when -to-dsn is set")
		}
		opts.VerifyDestination = dst
	}
	rep, err := reshard.PurgeFenced(ctx, src, req.Slots, opts)
	if err != nil {
		return nil, err
	}
	return &storage.PurgeFencedReport{
		SourceShard: sourceID.Shard,
		Slots:       req.Slots,
		DryRun:      req.DryRun,
		Details:     rep,
	}, nil
}

type postgresBackend struct {
	stores           wiring.Stores
	clk              clock.Clock
	pool             *pgxpool.Pool
	notifier         *pg.Notifier
	shardConnections []*pgShardConn
	routingDigest    atomic.Value // string
	closeFn          func()

	healthMu sync.Mutex
	migrated time.Time
}

func (b *postgresBackend) Close() error {
	if b.closeFn != nil {
		b.closeFn()
	}
	return nil
}

func (b *postgresBackend) Health() storage.HealthChecker { return b }
func (b *postgresBackend) EventBus() eventbus.Bus        { return b.stores.EventBus }
func (b *postgresBackend) ShardCount() int               { return b.stores.ShardCount() }
func (b *postgresBackend) IsUnavailable(err error) bool  { return pg.IsUnavailable(err) }
func (b *postgresBackend) WiringStores() wiring.Stores   { return b.stores }
func (b *postgresBackend) CoreStores() storage.CoreStores {
	return wrapCoreStores(b.stores, b.clk, nil, nil)
}

func (b *postgresBackend) RoutingDigest() string {
	v, _ := b.routingDigest.Load().(string)
	return v
}

func (b *postgresBackend) SwapShards(data []byte) (string, string, error) {
	if len(b.shardConnections) == 0 {
		return "", "", nil
	}
	_, nextLoc, err := wiring.ParseShardConfig(data)
	if err != nil {
		return "", "", err
	}
	if err := b.stores.SwapLocator(nextLoc); err != nil {
		return "", "", err
	}
	ver, digest := nextLoc.Identity()
	b.routingDigest.Store(digest)
	return ver, digest, nil
}

func (b *postgresBackend) CheckHealth(ctx context.Context, roles map[spi.Role]bool) storage.HealthReport {
	digest := b.RoutingDigest()
	if len(b.shardConnections) > 0 {
		rows, ready := b.shardReport(ctx, roles)
		var err error
		if !ready {
			err = errors.New("no serviceable shard")
		}
		return storage.HealthReport{
			Ready:         ready,
			Sharded:       true,
			RoutingDigest: digest,
			Shards:        rows,
			Err:           err,
		}
	}
	if b.pool == nil {
		return storage.HealthReport{Ready: true}
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := b.pool.Ping(probeCtx); err != nil {
		return storage.HealthReport{Ready: false, Err: fmt.Errorf("database unreachable: %w", err)}
	}
	if b.notifier != nil && !b.notifier.Ready() {
		return storage.HealthReport{Ready: false, Err: errors.New("notification listener not connected")}
	}
	b.healthMu.Lock()
	defer b.healthMu.Unlock()
	if time.Since(b.migrated) < time.Minute {
		return storage.HealthReport{Ready: true}
	}
	pending, err := pg.Pending(probeCtx, b.pool)
	if err != nil {
		return storage.HealthReport{Ready: false, Err: fmt.Errorf("check migrations: %w", err)}
	}
	if len(pending) > 0 {
		return storage.HealthReport{Ready: false, Err: fmt.Errorf("%d migrations not applied", len(pending))}
	}
	b.migrated = time.Now()
	return storage.HealthReport{Ready: true}
}

func (b *postgresBackend) shardReport(ctx context.Context, roles map[spi.Role]bool) ([]storage.ShardStatus, bool) {
	probeCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	parts := b.shardConnections
	rows := make([]storage.ShardStatus, len(parts))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(4, len(parts)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				rows[i] = parts[i].probe(probeCtx)
			}
		}()
	}
	for i := range parts {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	ready := false
	for _, status := range rows {
		usable := status.SQL && status.Migrations && status.Identity
		if roles[spi.RoleGateway] || len(roles) == 0 {
			usable = usable && status.Listen
		}
		ready = ready || usable
	}
	return rows, ready
}

func openSinglePostgres(ctx context.Context, dsn, listenDSN string, notifyShards int, migrate bool, clk clock.Clock, logger *slog.Logger) (*postgresBackend, error) {
	pool, err := pg.Open(ctx, dsn, "")
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	direct := pool
	if listenDSN != "" {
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
	n := pg.NewNotifier(direct, logger).WithShards(notifyShards).WithAuthority(pool, nil)
	nctx, cancel := context.WithCancel(ctx)
	notifierDone := make(chan struct{})
	go func() {
		defer close(notifierDone)
		n.Run(nctx)
	}()
	return &postgresBackend{
		stores:   pgwiring.Postgres(pool, n, clk),
		clk:      clk,
		pool:     pool,
		notifier: n,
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

type pgShardSnapshot struct {
	status        storage.ShardStatus
	checkedAt     time.Time
	metaCheckedAt time.Time
}

type pgShardConn struct {
	id           int
	pool, direct *pgxpool.Pool
	notifier     *pg.Notifier
	refreshMu    sync.Mutex
	latest       atomic.Pointer[pgShardSnapshot]
	verify       func(pg.DatabaseID) bool
}

func (p *pgShardConn) available(ctx context.Context) bool {
	if snap := p.latest.Load(); snap != nil {
		return snap.status.SQL && snap.status.Migrations && snap.status.Identity
	}
	status := p.probe(ctx)
	return status.SQL && status.Migrations && status.Identity
}

func (p *pgShardConn) runProbeLoop(ctx context.Context) {
	interval := pgShardProbeInterval
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.refreshOnce(ctx, false)
		}
	}
}

func (p *pgShardConn) probe(ctx context.Context) storage.ShardStatus {
	if ctx.Err() != nil {
		return storage.ShardStatus{Shard: p.id}
	}
	return p.refreshOnce(ctx, true)
}

func (p *pgShardConn) refreshOnce(ctx context.Context, forcePing bool) storage.ShardStatus {
	if ctx.Err() != nil || p.pool == nil {
		return storage.ShardStatus{Shard: p.id}
	}
	p.refreshMu.Lock()
	defer p.refreshMu.Unlock()
	if ctx.Err() != nil {
		return storage.ShardStatus{Shard: p.id}
	}
	prev := p.latest.Load()
	now := time.Now()
	if !forcePing && prev != nil && now.Sub(prev.checkedAt) < pgShardProbeInterval/2 {
		status := prev.status
		status.Listen = p.notifier != nil && p.notifier.Ready()
		return status
	}
	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	status := storage.ShardStatus{Shard: p.id, Listen: p.notifier != nil && p.notifier.Ready()}
	status.SQL = p.pool.Ping(probeCtx) == nil
	var metaCheckedAt time.Time
	if status.SQL {
		needMeta := prev == nil || !prev.status.SQL || !prev.status.Migrations || !prev.status.Identity ||
			prev.metaCheckedAt.IsZero() || now.Sub(prev.metaCheckedAt) >= pgShardMetadataInterval
		if !needMeta {
			status.Migrations = prev.status.Migrations
			status.Version = prev.status.Version
			status.Identity = prev.status.Identity
			metaCheckedAt = prev.metaCheckedAt
		} else {
			pending, err := pg.Pending(probeCtx, p.pool)
			status.Migrations = err == nil && len(pending) == 0
			_ = p.pool.QueryRow(probeCtx, `SELECT coalesce(max(version),0) FROM schema_migrations`).Scan(&status.Version)
			sqlID, sqlSchema, err := pg.DatabaseIdentity(probeCtx, p.pool)
			directID, directSchema, directErr := pg.DatabaseIdentity(probeCtx, p.direct)
			status.Identity = err == nil && directErr == nil && sqlID.Shard == p.id && sqlID == directID && sqlSchema == directSchema
			if status.Identity {
				status.Identity = pg.CheckNotificationPools(probeCtx, p.pool, p.direct) == nil
			}
			if status.Identity && p.verify != nil {
				status.Identity = p.verify(sqlID)
			}
			if status.Migrations && status.Identity {
				metaCheckedAt = time.Now()
			}
		}
	}
	p.latest.Store(&pgShardSnapshot{
		status:        status,
		checkedAt:     time.Now(),
		metaCheckedAt: metaCheckedAt,
	})
	return status
}

func openShardedPostgres(ctx context.Context, data []byte, notifyShards int, migrate bool, clk clock.Clock, logger *slog.Logger) (*postgresBackend, error) {
	config, locator, err := wiring.ParseShardConfig(data)
	if err != nil {
		return nil, err
	}
	if migrate {
		if err := migrateShardSet(ctx, config, locator); err != nil {
			return nil, err
		}
	}
	nctx, cancel := context.WithCancel(ctx)
	b := &postgresBackend{clk: clk}
	var stopped []<-chan struct{}
	var unregisterPool func()
	var unregisterShards []func()
	closeAll := func() {
		cancel()
		if unregisterPool != nil {
			unregisterPool()
		}
		for _, fn := range unregisterShards {
			fn()
		}
		for _, done := range stopped {
			<-done
		}
		for _, part := range b.shardConnections {
			if part.direct != nil {
				part.direct.Close()
			}
			if part.pool != nil {
				part.pool.Close()
			}
		}
	}
	fail := func(err error) (*postgresBackend, error) { closeAll(); return nil, err }
	parts := map[int]wiring.Stores{}
	identities := map[string]bool{}
	var identityMu sync.Mutex
	owners := map[string]int{}
	expected := map[int]string{}
	byID := map[int]wiring.ShardDatabase{}
	for _, db := range config.Databases {
		byID[db.ID] = db
	}
	for _, id := range locator.Shards() {
		db := byID[id]
		part := &pgShardConn{id: id}
		part.verify = func(identity pg.DatabaseID) bool {
			identityMu.Lock()
			defer identityMu.Unlock()
			if identity.Shard != id || identity.Instance == "" {
				return false
			}
			if owner, ok := owners[identity.Instance]; ok && owner != id {
				return false
			}
			if old, ok := expected[id]; ok && old != identity.Instance {
				return false
			}
			owners[identity.Instance], expected[id] = id, identity.Instance
			return true
		}
		b.shardConnections = append(b.shardConnections, part)
		if part.pool, err = pg.OpenShard(ctx, db.SQLDSN, false); err != nil {
			return fail(fmt.Errorf("shard %d SQL configuration invalid", id))
		}
		if part.direct, err = pg.OpenShard(ctx, db.DirectDSN, true); err != nil {
			return fail(fmt.Errorf("shard %d direct configuration invalid", id))
		}
		probe, stop := context.WithTimeout(ctx, 2*time.Second)
		reachable := part.direct.Ping(probe) == nil && part.pool.Ping(probe) == nil
		stop()
		if reachable || migrate {
			if err := pg.CheckNotificationPools(ctx, part.pool, part.direct); err != nil {
				return fail(fmt.Errorf("shard %d database connection mismatch", id))
			}
			if err = migrateOrCheckPG(ctx, part.direct, false); err != nil {
				return fail(fmt.Errorf("shard %d migrations unavailable", id))
			}
			sqlID, sqlSchema, identityErr := pg.DatabaseIdentity(ctx, part.pool)
			directID, directSchema, directErr := pg.DatabaseIdentity(ctx, part.direct)
			if identityErr != nil || directErr != nil || sqlID != directID || sqlSchema != directSchema || sqlID.Shard != id {
				return fail(fmt.Errorf("shard %d database identity mismatch", id))
			}
			if identities[sqlID.Instance] {
				return fail(fmt.Errorf("shard %d duplicates a database", id))
			}
			identities[sqlID.Instance] = true
			if !part.verify(sqlID) {
				return fail(fmt.Errorf("shard %d identity mismatch", id))
			}
			if err = migrateOrCheckPG(ctx, part.pool, false); err != nil {
				return fail(fmt.Errorf("shard %d SQL migrations unavailable", id))
			}
			var ver int
			_ = part.pool.QueryRow(ctx, `SELECT coalesce(max(version),0) FROM schema_migrations`).Scan(&ver)
			now := time.Now()
			part.latest.Store(&pgShardSnapshot{
				status:        storage.ShardStatus{Shard: id, SQL: true, Migrations: true, Version: ver, Identity: true},
				checkedAt:     now,
				metaCheckedAt: now,
			})
		} else {
			part.latest.Store(&pgShardSnapshot{
				status:    storage.ShardStatus{Shard: id},
				checkedAt: time.Now(),
			})
		}
		part.notifier = pg.NewNotifier(part.direct, logger).WithShards(notifyShards).WithAuthority(part.pool, part.verify)
		done := make(chan struct{})
		stopped = append(stopped, done)
		go func() { defer close(done); part.notifier.Run(nctx) }()
		probeDone := make(chan struct{})
		stopped = append(stopped, probeDone)
		go func() { defer close(probeDone); part.runProbeLoop(nctx) }()
		if reachable {
			ready, stop := context.WithTimeout(ctx, time.Second)
			ticker := time.NewTicker(10 * time.Millisecond)
			for !part.notifier.Ready() && ready.Err() == nil {
				select {
				case <-ready.Done():
				case <-ticker.C:
				}
			}
			ticker.Stop()
			stop()
		}
		parts[id] = pgwiring.PostgresShard(part.pool, part.notifier, clk, locator, id)
	}
	byShard := make(map[int]*pgShardConn, len(b.shardConnections))
	for _, part := range b.shardConnections {
		byShard[part.id] = part
	}
	b.stores, err = wiring.Sharded(nctx, locator, parts, wiring.ShardOptions{Available: func(ctx context.Context, id int) error {
		part := byShard[id]
		if part == nil {
			return shard.ErrUnavailable
		}
		if part.available(ctx) {
			return nil
		}
		return shard.ErrUnavailable
	}})
	if err != nil {
		return fail(err)
	}
	for _, part := range b.shardConnections {
		pool := part.pool
		unregisterShards = append(unregisterShards, metrics.RegisterShardPool(strconv.Itoa(part.id), func() (int32, int32, int32, int64, int64, time.Duration) {
			stat := pool.Stat()
			return stat.AcquiredConns(), stat.TotalConns(), stat.MaxConns(), stat.AcquireCount(), stat.EmptyAcquireCount(), stat.AcquireDuration()
		}))
	}
	unregisterPool = metrics.RegisterPool(func() (int32, int32, int32, int64, int64, time.Duration) {
		var acquired, total, capacity int32
		var acquires, empty int64
		var duration time.Duration
		for _, part := range b.shardConnections {
			stat := part.pool.Stat()
			acquired += stat.AcquiredConns()
			total += stat.TotalConns()
			capacity += stat.MaxConns()
			acquires += stat.AcquireCount()
			empty += stat.EmptyAcquireCount()
			duration += stat.AcquireDuration()
		}
		return acquired, total, capacity, acquires, empty, duration
	})
	_, digest := locator.Identity()
	b.routingDigest.Store(digest)
	b.closeFn = closeAll
	return b, nil
}

func migrateShardsBytes(ctx context.Context, data []byte, out io.Writer) error {
	config, locator, err := wiring.ParseShardConfig(data)
	if err != nil {
		return err
	}
	if err := migrateShardSet(ctx, config, locator); err != nil {
		return err
	}
	if out != nil {
		for _, id := range locator.Shards() {
			_, _ = fmt.Fprintf(out, "shard %d migrated\n", id)
		}
	}
	return nil
}

func migrateShardSet(ctx context.Context, config wiring.ShardConfig, locator shard.Locator) error {
	pools := make(map[int]*pgxpool.Pool, len(config.Databases))
	for _, db := range config.Databases {
		direct, err := pg.OpenDirect(ctx, db.DirectDSN)
		if err != nil {
			return fmt.Errorf("shard %d direct connection failed", db.ID)
		}
		defer direct.Close()
		pool, err := pg.OpenShard(ctx, db.SQLDSN, false)
		if err != nil {
			return fmt.Errorf("shard %d SQL configuration invalid", db.ID)
		}
		err = pg.CheckNotificationPools(ctx, pool, direct)
		pool.Close()
		if err != nil {
			return fmt.Errorf("shard %d database connection mismatch", db.ID)
		}
		if _, err := pg.Pending(ctx, direct); err != nil {
			return fmt.Errorf("shard %d migration history unavailable or incompatible", db.ID)
		}
		pools[db.ID] = direct
	}
	if err := pg.CheckShardAssignments(ctx, pools); err != nil {
		return err
	}
	identities := map[string]bool{}
	for _, id := range locator.Shards() {
		pool := pools[id]
		if err := pg.Migrate(ctx, pool); err != nil {
			return fmt.Errorf("shard %d migration failed", id)
		}
		if err := pg.InitShardIdentity(ctx, pool, id); err != nil {
			return fmt.Errorf("shard %d identity mismatch", id)
		}
		identity, _, err := pg.DatabaseIdentity(ctx, pool)
		if err != nil || identities[identity.Instance] {
			return fmt.Errorf("shard %d missing or duplicate identity", id)
		}
		identities[identity.Instance] = true
		if err := pg.BindShardSlots(ctx, pool, locator, id); err != nil {
			return fmt.Errorf("shard %d slot binding failed", id)
		}
	}
	return nil
}
