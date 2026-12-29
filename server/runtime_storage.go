package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/fsblob"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/s3blob"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/spi"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
)

var (
	shardProbeInterval    = time.Second
	shardMetadataInterval = time.Minute
)

type storage struct {
	shardConnections []*shardConnection
	routingDigest    atomic.Value // string
	wiring.Stores
	pool     *pgxpool.Pool
	notifier *pg.Notifier
}

func (s *storage) setRoutingDigest(d string) { s.routingDigest.Store(d) }

func (s *storage) getRoutingDigest() string {
	v, _ := s.routingDigest.Load().(string)
	return v
}

func (s *storage) metering(prices *usage.PriceList, limits map[string]usage.Limits, logger *slog.Logger) (*usage.Meter, *usage.Quotas) {
	spent := usage.NewSpentCache(s.Usage, 5*time.Second, clock.Real{})
	if len(limits) == 0 {
		return &usage.Meter{Store: s.Usage, Prices: prices, Deletions: s.Deletions, Logger: logger}, &usage.Quotas{Store: spent, Limits: limits}
	}
	return &usage.Meter{Store: spent, Prices: prices, Deletions: s.Deletions, Logger: logger}, &usage.Quotas{Store: spent, Limits: limits}
}

func openRuntimeStorage(ctx context.Context, cfg *Config, cs *catalogSources, clk clock.Clock, logger *slog.Logger) (*storage, func(), error) {
	switch cfg.Strategies.Storage.Provider {
	case "memory":
		return &storage{Stores: wiring.Memory(clk)}, func() {}, nil
	case "postgres":
		pgCfg, err := decodePGStorageConfig(cfg.Strategies.Storage)
		if err != nil {
			return nil, nil, err
		}
		migrateOnStart := true
		if pgCfg.MigrateOnStart != nil {
			migrateOnStart = *pgCfg.MigrateOnStart
		}
		if cs != nil && cs.shards != nil {
			doc, err := cs.shards.Load(ctx)
			if err != nil && !errors.Is(err, spiconfig.ErrNotFound) {
				return nil, nil, fmt.Errorf("load sources.shards: %w", err)
			}
			if len(doc.Single) > 0 {
				return openShardsBytes(ctx, doc.Single, pgCfg.NotifyShards, migrateOnStart, clk, logger)
			}
		}
		return openSinglePostgres(ctx, pgCfg.effectiveDSN(), pgCfg.effectiveListenDSN(), pgCfg.NotifyShards, migrateOnStart, clk, logger)
	default:
		return nil, nil, fmt.Errorf("unknown strategies.storage provider %q", cfg.Strategies.Storage.Provider)
	}
}

func openSinglePostgres(ctx context.Context, dsn, listenDSN string, notifyShards int, migrate bool, clk clock.Clock, logger *slog.Logger) (*storage, func(), error) {
	pool, err := pg.Open(ctx, dsn, "")
	if err != nil {
		return nil, nil, fmt.Errorf("connect postgres: %w", err)
	}
	direct := pool
	if listenDSN != "" {
		if direct, err = pg.OpenDirect(ctx, listenDSN); err != nil {
			pool.Close()
			return nil, nil, fmt.Errorf("connect postgres (listen): %w", err)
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
		return nil, nil, fmt.Errorf("check postgres connections: %w", err)
	}
	if err := migrateOrCheck(ctx, direct, migrate); err != nil {
		closeAll()
		return nil, nil, err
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
	return &storage{Stores: wiring.Postgres(pool, n, clk), pool: pool, notifier: n}, func() {
		cancel()
		unregisterPool()
		<-notifierDone
		closeAll()
	}, nil
}

func migrateOrCheck(ctx context.Context, pool *pgxpool.Pool, migrate bool) error {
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

func openArtifactsAndSandbox(ctx context.Context, cfg *Config, roles map[spi.Role]bool) (artifact.BlobStore, sandbox.Provider, []any, error) {
	var blobs artifact.BlobStore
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

	var (
		provider sandbox.Provider
		sbxDesc  []any
	)
	if cfg.Strategies.Sandbox.Provider != "" && cfg.Strategies.Sandbox.Provider != "none" && (roles[spi.RoleSandbox] || roles[spi.RoleJanitor]) {
		var err error
		if provider, sbxDesc, err = buildSandboxProvider(ctx, cfg.Strategies.Sandbox, blobs); err != nil {
			return nil, nil, nil, fmt.Errorf("sandbox: %w", err)
		}
	}
	return blobs, provider, sbxDesc, nil
}

type shardSnapshot struct {
	status        shardStatus
	checkedAt     time.Time
	metaCheckedAt time.Time
}

type shardConnection struct {
	id           int
	pool, direct *pgxpool.Pool
	notifier     *pg.Notifier
	refreshMu    sync.Mutex
	latest       atomic.Pointer[shardSnapshot]
	verify       func(pg.DatabaseID) bool
}

type shardStatus struct {
	Shard      int  `json:"shard"`
	SQL        bool `json:"sql"`
	Migrations bool `json:"migrations"`
	Version    int  `json:"migration_version"`
	Listen     bool `json:"listen"`
	Identity   bool `json:"identity"`
}

func openShardsBytes(ctx context.Context, data []byte, notifyShards int, migrate bool, clk clock.Clock, logger *slog.Logger) (*storage, func(), error) {
	config, locator, err := wiring.ParseShardConfig(data)
	if err != nil {
		return nil, nil, err
	}
	if migrate {
		if err := migrateShardSet(ctx, config, locator); err != nil {
			return nil, nil, err
		}
	}
	nctx, cancel := context.WithCancel(ctx)
	st := &storage{}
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
		for _, part := range st.shardConnections {
			if part.direct != nil {
				part.direct.Close()
			}
			if part.pool != nil {
				part.pool.Close()
			}
		}
	}
	fail := func(err error) (*storage, func(), error) { closeAll(); return nil, nil, err }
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
		part := &shardConnection{id: id}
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
		st.shardConnections = append(st.shardConnections, part)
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
			if err = migrateOrCheck(ctx, part.direct, false); err != nil {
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
			if err = migrateOrCheck(ctx, part.pool, false); err != nil {
				return fail(fmt.Errorf("shard %d SQL migrations unavailable", id))
			}
			var ver int
			_ = part.pool.QueryRow(ctx, `SELECT coalesce(max(version),0) FROM schema_migrations`).Scan(&ver)
			now := time.Now()
			part.latest.Store(&shardSnapshot{
				status:        shardStatus{Shard: id, SQL: true, Migrations: true, Version: ver, Identity: true},
				checkedAt:     now,
				metaCheckedAt: now,
			})
		} else {
			part.latest.Store(&shardSnapshot{
				status:    shardStatus{Shard: id},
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
		parts[id] = wiring.PostgresShard(part.pool, part.notifier, clk, locator, id)
	}
	byShard := make(map[int]*shardConnection, len(st.shardConnections))
	for _, part := range st.shardConnections {
		byShard[part.id] = part
	}
	st.Stores, err = wiring.Sharded(nctx, locator, parts, wiring.ShardOptions{Available: func(ctx context.Context, id int) error {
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
	for _, part := range st.shardConnections {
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
		for _, part := range st.shardConnections {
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
	st.setRoutingDigest(digest)
	return st, closeAll, nil
}

func migrateShardsBytes(ctx context.Context, data []byte, out io.Writer) error {
	config, locator, err := wiring.ParseShardConfig(data)
	if err != nil {
		return err
	}
	if err := migrateShardSet(ctx, config, locator); err != nil {
		return err
	}
	for _, id := range locator.Shards() {
		_, _ = fmt.Fprintf(out, "shard %d migrated\n", id)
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

func (p *shardConnection) available(ctx context.Context) bool {
	if snap := p.latest.Load(); snap != nil {
		return snap.status.SQL && snap.status.Migrations && snap.status.Identity
	}
	status := p.probe(ctx)
	return status.SQL && status.Migrations && status.Identity
}

func (p *shardConnection) runProbeLoop(ctx context.Context) {
	interval := shardProbeInterval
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

func (p *shardConnection) probe(ctx context.Context) shardStatus {
	if ctx.Err() != nil {
		return shardStatus{Shard: p.id}
	}
	return p.refreshOnce(ctx, true)
}

func (p *shardConnection) refreshOnce(ctx context.Context, forcePing bool) shardStatus {
	if ctx.Err() != nil || p.pool == nil {
		return shardStatus{Shard: p.id}
	}
	p.refreshMu.Lock()
	defer p.refreshMu.Unlock()
	if ctx.Err() != nil {
		return shardStatus{Shard: p.id}
	}
	prev := p.latest.Load()
	now := time.Now()
	if !forcePing && prev != nil && now.Sub(prev.checkedAt) < shardProbeInterval/2 {
		status := prev.status
		status.Listen = p.notifier != nil && p.notifier.Ready()
		return status
	}
	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	status := shardStatus{Shard: p.id, Listen: p.notifier != nil && p.notifier.Ready()}
	status.SQL = p.pool.Ping(probeCtx) == nil
	var metaCheckedAt time.Time
	if status.SQL {
		needMeta := prev == nil || !prev.status.SQL || !prev.status.Migrations || !prev.status.Identity ||
			prev.metaCheckedAt.IsZero() || now.Sub(prev.metaCheckedAt) >= shardMetadataInterval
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
	p.latest.Store(&shardSnapshot{
		status:        status,
		checkedAt:     time.Now(),
		metaCheckedAt: metaCheckedAt,
	})
	return status
}

type readiness struct {
	st        *storage
	roles     map[spi.Role]bool
	serving   func() bool
	lifecycle *LifecycleManager

	mu       sync.Mutex
	migrated time.Time
}

func (r *readiness) check(ctx context.Context) error {
	if r.lifecycle != nil {
		if err := r.lifecycle.ReadyAll(ctx); err != nil {
			return err
		}
	}
	if len(r.st.shardConnections) > 0 {
		return r.checkShards(ctx)
	}
	if r.st.pool == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := r.st.pool.Ping(ctx); err != nil {
		return fmt.Errorf("database unreachable: %w", err)
	}
	if !r.st.notifier.Ready() {
		return errors.New("notification listener not connected")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if time.Since(r.migrated) < time.Minute {
		return nil
	}
	pending, err := pg.Pending(ctx, r.st.pool)
	if err != nil {
		return fmt.Errorf("check migrations: %w", err)
	}
	if len(pending) > 0 {
		return fmt.Errorf("%d migrations not applied", len(pending))
	}
	r.migrated = time.Now()
	return nil
}

func (r *readiness) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if r.serving != nil && !r.serving() {
		http.Error(w, "not accepting work", http.StatusServiceUnavailable)
		return
	}
	if digest := r.st.getRoutingDigest(); digest != "" {
		w.Header().Set("X-Yanshi-Routing", digest)
	}
	if len(r.st.shardConnections) > 0 {
		if r.lifecycle != nil {
			if err := r.lifecycle.ReadyAll(req.Context()); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
		}
		rows, ready := r.shardReport(req.Context())
		w.Header().Set("Content-Type", "application/json")
		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ready": ready, "shards": rows})
		return
	}
	if err := r.check(req.Context()); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (r *readiness) shardReport(ctx context.Context) ([]shardStatus, bool) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	parts := r.st.shardConnections
	rows := make([]shardStatus, len(parts))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(4, len(parts)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				rows[i] = parts[i].probe(ctx)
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
		if r.roles[spi.RoleGateway] || len(r.roles) == 0 {
			usable = usable && status.Listen
		}
		ready = ready || usable
	}
	return rows, ready
}

func (r *readiness) checkShards(ctx context.Context) error {
	_, ready := r.shardReport(ctx)
	if !ready {
		return errors.New("no serviceable shard")
	}
	return nil
}
