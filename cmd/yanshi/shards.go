package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

var (
	shardWatchInterval    = 5 * time.Second
	shardProbeInterval    = time.Second
	shardMetadataInterval = time.Minute
)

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

func readShardConfigResolved(path string) ([]byte, error) {
	clean := filepath.Clean(path)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		clean = resolved
	}
	return os.ReadFile(clean) //nolint:gosec // G703: operator-supplied CLI config path
}

func openShards(ctx context.Context, path string, notifyShards int, migrate bool, clk clock.Clock, logger *slog.Logger) (*storage, func(), error) {
	data, err := readShardConfigResolved(path)
	if err != nil {
		return nil, nil, err
	}
	lastHash := sha256.Sum256(data)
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
	reload := func(force bool) {
		raw, err := readShardConfigResolved(path)
		if err != nil {
			metrics.ReleaseReloadErrors.WithLabelValues().Inc()
			if logger != nil {
				logger.Warn("shard config reload read failed", "err_code", tracing.ErrorCode(err))
			}
			return
		}
		sum := sha256.Sum256(raw)
		if !force && sum == lastHash {
			return
		}
		_, nextLoc, err := wiring.ParseShardConfig(raw)
		if err != nil {
			metrics.ReleaseReloadErrors.WithLabelValues().Inc()
			if logger != nil {
				logger.Warn("shard config reload parse failed", "err_code", tracing.ErrorCode(err))
			}
			return
		}
		if err := st.SwapLocator(nextLoc); err != nil {
			metrics.ReleaseReloadErrors.WithLabelValues().Inc()
			if logger != nil {
				logger.Warn("shard locator swap rejected", "err_code", tracing.ErrorCode(err))
			}
			return
		}
		lastHash = sum
		ver, nextDigest := nextLoc.Identity()
		st.setRoutingDigest(nextDigest)
		if logger != nil {
			logger.Info("shard locator reloaded", "version", ver, "digest", nextDigest)
		}
	}
	reloadCh := make(chan os.Signal, 1)
	signal.Notify(reloadCh, syscall.SIGHUP)
	reloadDone := make(chan struct{})
	stopped = append(stopped, reloadDone)
	go func() {
		defer close(reloadDone)
		defer signal.Stop(reloadCh)
		var tickCh <-chan time.Time
		if shardWatchInterval > 0 {
			ticker := time.NewTicker(shardWatchInterval)
			defer ticker.Stop()
			tickCh = ticker.C
		}
		for {
			select {
			case <-nctx.Done():
				return
			case <-reloadCh:
				reload(true)
			case <-tickCh:
				reload(false)
			}
		}
	}()
	return st, closeAll, nil
}

func migrateShards(ctx context.Context, path string) error {
	data, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // G703: operator-supplied CLI config path
	if err != nil {
		return err
	}
	config, locator, err := wiring.ParseShardConfig(data)
	if err != nil {
		return err
	}
	if err := migrateShardSet(ctx, config, locator); err != nil {
		return err
	}
	for _, id := range locator.Shards() {
		fmt.Printf("shard %d migrated\n", id)
	}
	return nil
}

// 所有分片通过只读预检后才允许在第一个库上改表。跨库 DDL 仍需逐库
// 提交，中途失败后保留已经完成的进度，修复原因并用相同配置重跑。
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

type shardStatus struct {
	Shard      int  `json:"shard"`
	SQL        bool `json:"sql"`
	Migrations bool `json:"migrations"`
	Version    int  `json:"migration_version"`
	Listen     bool `json:"listen"`
	Identity   bool `json:"identity"`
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

// refreshOnce 执行轻量 Ping 探活；仅在首次未核验、故障恢复或超过 shardMetadataInterval 后复查迁移与库身份。
// 调用方自带 ctx 且同步返回，不派生脱离生命周期的后台协程，避免 closeAll 关闭连接池后发生竞态。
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
