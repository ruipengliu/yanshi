package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/fsblob"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/s3blob"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

// devPGDSN 对应 docker-compose.yml 中的开发数据库。
const devPGDSN = "postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable" //nolint:gosec // G101: local docker-compose dev database DSN

// storage 是 serve 打开的存储及其运行状态（就绪检查用）。
type storage struct {
	shardConnections []*shardConnection
	routingDigest    atomic.Value // string
	wiring.Stores
	// pool 与 notifier 只在 PostgreSQL 存储时非 nil。
	pool     *pgxpool.Pool
	notifier *pg.Notifier
}

func (s *storage) setRoutingDigest(d string) { s.routingDigest.Store(d) }

func (s *storage) getRoutingDigest() string {
	v, _ := s.routingDigest.Load().(string)
	return v
}

// openStorage 按 kind 创建存储。postgres 模式下多个 serve 进程可共享同一数据库水平扩展。
// listenDSN 非空时，LISTEN、批量投递与迁移锁经它直连（SQL 走 dsn，可以是 PgBouncer 的事务池：事务池不保留会话状态，
// LISTEN 与会话级 advisory lock 在其上不可用）。notifyShards 是 PostgreSQL 通知的分片数，
// 所有进程须一致。migrate 为 false 时不执行迁移，只检查迁移都已应用（生产中由独立的 yanshi migrate 任务执行）。
func openStorage(ctx context.Context, kind, dsn, listenDSN string, notifyShards int, migrate bool, clk clock.Clock, logger *slog.Logger) (*storage, func(), error) {
	switch kind {
	case "memory":
		return &storage{Stores: wiring.Memory(clk)}, func() {}, nil
	case "postgres":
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
	return nil, nil, fmt.Errorf("unknown -storage (memory | postgres)")
}

// migrateOrCheck 在开发时直接迁移；生产中迁移由独立任务完成，这里只确认没有遗漏：版本不一致的进程不应启动。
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

// migrateCmd 应用 PostgreSQL 迁移后退出。多个进程同时启动时由迁移锁串行化；生产部署中作为发布前的独立任务运行，
// 使大表上的迁移（如 CREATE INDEX CONCURRENTLY，pg.NoTransaction）不必在每个 serve 进程启动时执行。
func migrateCmd(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	shards := cli.PrivateString(fs, "shards", os.Getenv("YANSHI_SHARDS"), "分片部署配置 JSON")
	// 迁移持会话级 advisory lock，须直连：优先取直连地址（YANSHI_PG_LISTEN_DSN），而不是可能经事务池的 YANSHI_PG_DSN。
	dsn := cli.PrivateString(fs, "pg-dsn", cli.EnvOr("YANSHI_PG_LISTEN_DSN", cli.EnvOr("YANSHI_PG_DSN", devPGDSN)), "直连 PostgreSQL 的地址（不能经 PgBouncer 事务池）")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *shards != "" {
		return migrateShards(ctx, *shards)
	}
	pool, err := pg.OpenDirect(ctx, *dsn)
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
	fmt.Printf("applied %d migration(s)\n", len(pending))
	return nil
}

func (cfg *serveConfig) openStorage(ctx context.Context, clk clock.Clock, logger *slog.Logger) (*storage, func(), error) {
	if cfg.shards != "" {
		return openShards(ctx, cfg.shards, cfg.notifyShards, cfg.migrate, clk, logger)
	}
	return openStorage(ctx, cfg.storageKind, cfg.dsn, cfg.listenDSN, cfg.notifyShards, cfg.migrate, clk, logger)
}

func (cfg *serveConfig) openArtifacts(ctx context.Context) (artifact.BlobStore, sandbox.Provider, error) {
	roles := cfg.roles
	var blobs artifact.BlobStore
	switch cfg.blobKind {
	case "fs":
		blobs = fsblob.Store{Dir: cfg.blobDir}
	case "s3":
		var ak, sk string
		if !cfg.s3IAMAuth {
			ak = cli.EnvOr("YANSHI_S3_ACCESS_KEY", "yanshi")
			sk = cli.EnvOr("YANSHI_S3_SECRET_KEY", "yanshi-dev-secret")
		}
		s3, err := s3blob.New(ctx, s3blob.Config{
			Endpoint: cfg.s3Endpoint, Bucket: cfg.s3Bucket, UseSSL: cfg.s3SSL,
			AccessKey: ak, SecretKey: sk,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("connect s3: %w", err)
		}
		blobs = s3
	}
	// 只有执行沙箱调用（sandbox）与销毁工作区（janitor）的角色需要 Provider：其余角色只登记沙箱工具，
	// 不持有沙箱的权限（K8s 下只有这两个角色绑定沙箱命名空间的 ServiceAccount）。
	var provider sandbox.Provider
	if cfg.sbx.Enabled() && (roles["sandbox"] || roles["janitor"]) {
		var err error
		if provider, err = cfg.sbx.Provider(ctx, blobs); err != nil {
			return nil, nil, fmt.Errorf("sandbox: %w", err)
		}
	}
	return blobs, provider, nil
}
