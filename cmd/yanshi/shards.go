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

var shardWatchInterval = 5 * time.Second

type shardConnection struct {
	id           int
	pool, direct *pgxpool.Pool
	notifier     *pg.Notifier
	mu           sync.Mutex
	checked      time.Time
	refreshing   chan struct{}
	status       shardStatus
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
		if part.pool, err = openShardPool(ctx, db.SQLDSN, false); err != nil {
			return fail(fmt.Errorf("shard %d SQL configuration invalid", id))
		}
		if part.direct, err = openShardPool(ctx, db.DirectDSN, true); err != nil {
			return fail(fmt.Errorf("shard %d direct configuration invalid", id))
		}
		probe, stop := context.WithTimeout(ctx, 2*time.Second)
		reachable := part.direct.Ping(probe) == nil && part.pool.Ping(probe) == nil
		stop()
		if reachable || migrate {
			if err = migrateOrCheck(ctx, part.direct, migrate); err != nil {
				return fail(fmt.Errorf("shard %d migrations unavailable", id))
			}
			if migrate {
				if err = pg.InitShardIdentity(ctx, part.direct, id); err != nil {
					return fail(fmt.Errorf("shard %d identity mismatch", id))
				}
				if err = pg.BindShardSlots(ctx, part.direct, locator, id); err != nil {
					return fail(fmt.Errorf("shard %d slot binding failed", id))
				}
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
		}
		part.notifier = pg.NewNotifier(part.direct, logger).WithShards(notifyShards)
		done := make(chan struct{})
		stopped = append(stopped, done)
		go func() { defer close(done); part.notifier.Run(nctx) }()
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
	st.Stores, err = wiring.Sharded(nctx, locator, parts, wiring.ShardOptions{Available: func(ctx context.Context, id int) error {
		for _, part := range st.shardConnections {
			if part.id == id {
				status := part.probe(ctx)
				if status.SQL && status.Migrations && status.Identity {
					return nil
				}
			}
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
			if logger != nil {
				logger.Warn("shard config reload parse failed", "err_code", tracing.ErrorCode(err))
			}
			return
		}
		if err := st.SwapLocator(nextLoc); err != nil {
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
	byID := map[int]wiring.ShardDatabase{}
	identities := map[string]bool{}
	for _, db := range config.Databases {
		byID[db.ID] = db
	}
	for _, id := range locator.Shards() {
		pool, err := pg.OpenDirect(ctx, byID[id].DirectDSN)
		if err != nil {
			return fmt.Errorf("shard %d direct connection failed", id)
		}
		err = pg.Migrate(ctx, pool)
		if err == nil {
			err = pg.InitShardIdentity(ctx, pool, id)
		}
		if err == nil {
			err = pg.BindShardSlots(ctx, pool, locator, id)
		}
		identity, _, identityErr := pg.DatabaseIdentity(ctx, pool)
		pool.Close()
		if err != nil || identityErr != nil {
			return fmt.Errorf("shard %d migration or identity failed", id)
		}
		if identities[identity.Instance] {
			return fmt.Errorf("shard %d duplicates a database", id)
		}
		identities[identity.Instance] = true
		fmt.Printf("shard %d migrated\n", id)
	}
	return nil
}

// 先构造可重连的池，断片不妨碍健康片冷启动；每条 SQL 与建连都有上界。
func openShardPool(ctx context.Context, dsn string, direct bool) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.ConnectTimeout = time.Second
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnLifetimeJitter = 5 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = 30 * time.Second
	if !direct {
		cfg.ConnConfig.RuntimeParams["statement_timeout"] = "2000"
		cfg.ConnConfig.RuntimeParams["lock_timeout"] = "1000"
	}
	if direct {
		cfg.MaxConns = 4
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

type shardStatus struct {
	Shard      int  `json:"shard"`
	SQL        bool `json:"sql"`
	Migrations bool `json:"migrations"`
	Version    int  `json:"migration_version"`
	Listen     bool `json:"listen"`
	Identity   bool `json:"identity"`
}

func (p *shardConnection) probe(ctx context.Context) shardStatus {
	// 刷新只由一个协程负责。过期时所有调用者都可按自己的截止时间退出，
	// 不持互斥锁等待网络，也不让某个已取消请求污染整个分片的缓存。
	p.mu.Lock()
	if time.Since(p.checked) < time.Second {
		status := p.status
		p.mu.Unlock()
		status.Listen = p.notifier != nil && p.notifier.Ready()
		return status
	}
	if p.refreshing == nil {
		p.refreshing = make(chan struct{})
		go p.refresh(context.WithoutCancel(ctx))
	}
	done := p.refreshing
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		return shardStatus{Shard: p.id}
	case <-done:
		p.mu.Lock()
		defer p.mu.Unlock()
		if time.Since(p.checked) >= time.Second {
			return shardStatus{Shard: p.id}
		}
		return p.status
	}
}

func (p *shardConnection) refresh(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	status := shardStatus{Shard: p.id, Listen: p.notifier != nil && p.notifier.Ready()}
	status.SQL = p.pool.Ping(ctx) == nil
	if status.SQL {
		pending, err := pg.Pending(ctx, p.pool)
		status.Migrations = err == nil && len(pending) == 0
		_ = p.pool.QueryRow(ctx, `SELECT coalesce(max(version),0) FROM schema_migrations`).Scan(&status.Version)
		sqlID, sqlSchema, err := pg.DatabaseIdentity(ctx, p.pool)
		directID, directSchema, directErr := pg.DatabaseIdentity(ctx, p.direct)
		status.Identity = err == nil && directErr == nil && sqlID.Shard == p.id && sqlID == directID && sqlSchema == directSchema
		if status.Identity && p.verify != nil {
			status.Identity = p.verify(sqlID)
		}
	}
	p.mu.Lock()
	p.checked, p.status = time.Now(), status
	close(p.refreshing)
	p.refreshing = nil
	p.mu.Unlock()
}
