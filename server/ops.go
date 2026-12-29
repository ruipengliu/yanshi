package server

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/reshard"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
)

const (
	defaultDevPGDSN = "postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable" //nolint:gosec // G101: local docker-compose dev database DSN
	outboxUsageText = `usage:
  yanshi outbox rotate-epoch [-config yanshi.yaml] [-profile ...] -yes   在 PITR 恢复后、重新开放流量前轮转 outbox_stream 世代`
)

type pgStorageConfig struct {
	DSN            string `yaml:"dsn"`
	ListenDSN      string `yaml:"listen_dsn"`
	NotifyShards   int    `yaml:"notify_shards"`
	MigrateOnStart *bool  `yaml:"migrate_on_start"`
	Sharded        bool   `yaml:"sharded"`
}

func decodePGStorageConfig(spec StrategySpec) (pgStorageConfig, error) {
	var cfg pgStorageConfig
	if err := spec.Config.AsRawConfig().Decode(&cfg); err != nil {
		return pgStorageConfig{}, err
	}
	if cfg.NotifyShards <= 0 {
		cfg.NotifyShards = 1
	}
	return cfg, nil
}

func (c pgStorageConfig) effectiveDirectDSN() string {
	if s := strings.TrimSpace(c.ListenDSN); s != "" {
		return s
	}
	if s := strings.TrimSpace(c.DSN); s != "" {
		return s
	}
	return cli.EnvOr("YANSHI_PG_LISTEN_DSN", cli.EnvOr("YANSHI_PG_DSN", defaultDevPGDSN))
}

func (c pgStorageConfig) effectiveDSN() string {
	if s := strings.TrimSpace(c.DSN); s != "" {
		return s
	}
	return cli.EnvOr("YANSHI_PG_DSN", defaultDevPGDSN)
}

func (c pgStorageConfig) effectiveListenDSN() string {
	if s := strings.TrimSpace(c.ListenDSN); s != "" {
		return s
	}
	return os.Getenv("YANSHI_PG_LISTEN_DSN")
}

// Migrate applies pending storage migrations using YAML v2 -config / -profile.
func (a *App) Migrate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	configPath := cli.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "YAML v2 配置文件路径")
	profile := fs.String("profile", "", "覆盖配置中的部署 Profile（例如 selfhost）")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected argument: migrate accepts flags only")
	}
	cfg, err := LoadConfig(LoadOptions{ConfigPath: *configPath, ProfileOverride: *profile}, a.reg)
	if err != nil {
		return err
	}
	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	return a.MigrateConfig(runCtx, cfg)
}

// MigrateConfig applies migrations for a resolved YAML v2 Config.
func (a *App) MigrateConfig(ctx context.Context, cfg *Config) error {
	if cfg == nil {
		return errors.New("migrate: config is required")
	}
	if cfg.Strategies.Storage.Provider == "memory" {
		_, _ = fmt.Fprintln(a.stdout, "memory storage requires no migrations")
		return nil
	}
	if cfg.Strategies.Storage.Provider != "postgres" {
		return fmt.Errorf("migrate: storage provider %q does not register a migrator yet", cfg.Strategies.Storage.Provider)
	}
	cs, err := openCatalogSources(ctx, cfg, a.reg)
	if err != nil {
		return err
	}
	if cs.shards != nil {
		doc, err := cs.shards.Load(ctx)
		if err != nil && !errors.Is(err, spiconfig.ErrNotFound) {
			return fmt.Errorf("load sources.shards: %w", err)
		}
		if len(doc.Single) > 0 {
			return migrateShardsBytes(ctx, doc.Single, a.stdout)
		}
	}
	pgCfg, err := decodePGStorageConfig(cfg.Strategies.Storage)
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
	_, _ = fmt.Fprintf(a.stdout, "applied %d migration(s)\n", len(pending))
	return nil
}

// Outbox runs outbox operational subcommands (rotate-epoch).
func (a *App) Outbox(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("outbox requires a subcommand (rotate-epoch)")
	}
	switch args[0] {
	case "-h", "--help", "help":
		_, _ = fmt.Fprintln(a.stdout, outboxUsageText)
		return nil
	case "rotate-epoch":
		return a.outboxRotateEpochCmd(ctx, args[1:])
	default:
		return errors.New("unknown outbox subcommand (rotate-epoch)")
	}
}

func (a *App) outboxRotateEpochCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("outbox rotate-epoch", flag.ContinueOnError)
	configPath := cli.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "YAML v2 配置文件路径")
	profile := fs.String("profile", "", "覆盖配置中的部署 Profile（例如 selfhost）")
	yes := fs.Bool("yes", false, "确认轮转 outbox_stream 世代（会使既有消费游标失效，仅在 PITR 恢复后执行）")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected argument: outbox rotate-epoch accepts flags only")
	}
	if !*yes {
		return errors.New("outbox rotate-epoch invalidates all consumer cursors; re-run with -yes after PITR recovery and before reopening traffic")
	}
	cfg, err := LoadConfig(LoadOptions{ConfigPath: *configPath, ProfileOverride: *profile}, a.reg)
	if err != nil {
		return err
	}
	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	return a.RotateOutboxEpoch(runCtx, cfg, true, a.stdout)
}

// RotateOutboxEpoch rotates the outbox stream epoch for the configured storage backend.
func (a *App) RotateOutboxEpoch(ctx context.Context, cfg *Config, confirmed bool, out io.Writer) error {
	if !confirmed {
		return errors.New("outbox rotate-epoch invalidates all consumer cursors; re-run with -yes after PITR recovery and before reopening traffic")
	}
	if cfg == nil {
		return errors.New("outbox rotate-epoch requires a configuration")
	}
	if cfg.Strategies.Storage.Provider != "postgres" {
		return fmt.Errorf("outbox rotate-epoch requires a durable storage backend (got %q)", cfg.Strategies.Storage.Provider)
	}
	cs, err := openCatalogSources(ctx, cfg, a.reg)
	if err != nil {
		return err
	}
	if cs.shards != nil {
		doc, err := cs.shards.Load(ctx)
		if err != nil && !errors.Is(err, spiconfig.ErrNotFound) {
			return err
		}
		if len(doc.Single) > 0 {
			scfg, locator, err := wiring.ParseShardConfig(doc.Single)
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
				if _, err := fmt.Fprintf(out, "shard %d outbox epoch rotated\n", id); err != nil {
					return err
				}
			}
			return nil
		}
	}
	pgCfg, err := decodePGStorageConfig(cfg.Strategies.Storage)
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
	_, err = fmt.Fprintln(out, "outbox epoch rotated")
	return err
}

// Reshard runs online Pre-Copy slot migration or purge-fenced cleanup.
// Operators can either supply -config / -profile with -from-shard / -to-shard
// (resolving DirectDSN via sources.shards) or pass -from-dsn / -to-dsn directly.
func (a *App) Reshard(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] == "purge-fenced" {
		return a.reshardPurgeFencedCmd(ctx, args[1:])
	}
	fs := flag.NewFlagSet("reshard", flag.ContinueOnError)
	configPath := cli.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "可选 YAML v2 配置文件路径（用于按分片编号解析 DirectDSN）")
	profile := fs.String("profile", "", "可选部署 Profile")
	fromShard := fs.Int("from-shard", -1, "源分片编号（配合 -config 从 sources.shards 解析）")
	toShard := fs.Int("to-shard", -1, "目标分片编号（配合 -config 从 sources.shards 解析）")
	fromDSN := cli.PrivateString(fs, "from-dsn", "", "源分片直连 PostgreSQL DSN")
	toDSN := cli.PrivateString(fs, "to-dsn", "", "目标分片直连 PostgreSQL DSN")
	slotsRaw := fs.String("slots", "", "待迁移槽位列表或闭区间，例如 0-127,256")
	targetShard := fs.Int("target-shard", -1, "目标分片编号（写入源库 slot_fences）")
	generation := fs.Int64("generation", 0, "预期的源槽位世代，初次为 0，同一操作重试保持不变")
	drainTimeout := fs.Duration("drain-timeout", 15*time.Second, "等待活跃租约和事务锁的超时")
	abortOnDrainTimeout := fs.Bool("abort-on-drain-timeout", false, "排空超时后自动回滚源端 draining 并清理目标预留")
	preCopy := fs.Bool("pre-copy", true, "先通过源库只读快照在线 Pre-Copy，再进入排空与增量切换，缩短写入停顿窗口")
	purgeSource := fs.Bool("purge-source", false, "切换成功后立即按外键逆序清理源分片已迁出槽位（默认保留 fenced 供后续 purge-fenced 清理）")
	dryRun := fs.Bool("dry-run", false, "预检两端归属和表结构并统计待迁移行数，不修改数据库")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}

	resolvedFrom, resolvedTo := *fromDSN, *toDSN
	resolvedTarget := *targetShard
	if resolvedTarget < 0 && *toShard >= 0 {
		resolvedTarget = *toShard
	}
	if (*fromShard >= 0 || *toShard >= 0) && (resolvedFrom == "" || resolvedTo == "") {
		byID, err := a.loadShardDSNMap(ctx, *configPath, *profile)
		if err != nil {
			return err
		}
		if resolvedFrom == "" && *fromShard >= 0 {
			resolvedFrom = byID[*fromShard]
		}
		if resolvedTo == "" && *toShard >= 0 {
			resolvedTo = byID[*toShard]
		}
	}

	if resolvedFrom == "" || resolvedTo == "" || *slotsRaw == "" || resolvedTarget < 0 || *generation < 0 {
		return errors.New("reshard requires -from-dsn/-from-shard, -to-dsn/-to-shard, -slots, a non-negative -target-shard and generation")
	}
	slots, err := reshard.ParseSlotSpec(*slotsRaw)
	if err != nil {
		return err
	}
	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	src, err := pg.OpenDirect(runCtx, resolvedFrom)
	if err != nil {
		return fmt.Errorf("connect source: %w", err)
	}
	defer src.Close()
	dst, err := pg.OpenDirect(runCtx, resolvedTo)
	if err != nil {
		return fmt.Errorf("connect target: %w", err)
	}
	defer dst.Close()

	sourceID, _, err := pg.DatabaseIdentity(runCtx, src)
	if err != nil {
		return fmt.Errorf("source identity: %w", err)
	}
	targetID, _, err := pg.DatabaseIdentity(runCtx, dst)
	if err != nil {
		return fmt.Errorf("destination identity: %w", err)
	}
	if sourceID.Instance == targetID.Instance || sourceID.Shard == targetID.Shard || targetID.Shard != resolvedTarget {
		return errors.New("reshard requires distinct initialized shards and a matching -target-shard")
	}
	rep, err := reshard.MoveSlots(runCtx, src, dst, slots, reshard.Options{
		TargetShard:         resolvedTarget,
		RequireEmpty:        true,
		Generation:          *generation,
		DrainTimeout:        *drainTimeout,
		AbortOnDrainTimeout: *abortOnDrainTimeout,
		PreCopy:             *preCopy,
		PurgeSource:         *purgeSource,
		DryRun:              *dryRun,
	})
	if err != nil {
		return err
	}
	enc := json.NewEncoder(a.stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(rep)
}

func (a *App) reshardPurgeFencedCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("reshard purge-fenced", flag.ContinueOnError)
	configPath := cli.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "可选 YAML v2 配置文件路径")
	profile := fs.String("profile", "", "可选部署 Profile")
	fromShard := fs.Int("from-shard", -1, "待清理的源分片编号（配合 -config 解析）")
	toShard := fs.Int("to-shard", -1, "可选目标分片编号（配合 -config 解析）")
	fromDSN := cli.PrivateString(fs, "from-dsn", "", "待清理的源分片直连 PostgreSQL DSN")
	toDSN := cli.PrivateString(fs, "to-dsn", "", "可选目标分片直连 PostgreSQL DSN")
	slotsRaw := fs.String("slots", "", "待清理的已封写槽位列表或闭区间，例如 0-127,256")
	moveID := fs.String("move-id", "", "可选预期迁槽批次 UUID")
	minGeneration := fs.Int64("min-generation", 0, "可选最小预期槽位世代")
	lockTimeout := fs.Duration("lock-timeout", 15*time.Second, "获取槽位排他锁的超时")
	dryRun := fs.Bool("dry-run", false, "仅安全核对并统计待清理行数，不删除数据")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}
	resolvedFrom, resolvedTo := *fromDSN, *toDSN
	if (*fromShard >= 0 || *toShard >= 0) && (resolvedFrom == "" || resolvedTo == "") {
		byID, err := a.loadShardDSNMap(ctx, *configPath, *profile)
		if err != nil {
			return err
		}
		if resolvedFrom == "" && *fromShard >= 0 {
			resolvedFrom = byID[*fromShard]
		}
		if resolvedTo == "" && *toShard >= 0 {
			resolvedTo = byID[*toShard]
		}
	}
	if resolvedFrom == "" || *slotsRaw == "" || *minGeneration < 0 {
		return errors.New("reshard purge-fenced requires -from-dsn/-from-shard, -slots and a non-negative -min-generation")
	}
	slots, err := reshard.ParseSlotSpec(*slotsRaw)
	if err != nil {
		return err
	}
	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	src, err := pg.OpenDirect(runCtx, resolvedFrom)
	if err != nil {
		return fmt.Errorf("connect source: %w", err)
	}
	defer src.Close()

	opts := reshard.PurgeOptions{
		ExpectedMoveID: *moveID,
		MinGeneration:  *minGeneration,
		LockTimeout:    *lockTimeout,
		DryRun:         *dryRun,
	}
	if resolvedTo != "" {
		dst, err := pg.OpenDirect(runCtx, resolvedTo)
		if err != nil {
			return fmt.Errorf("connect destination: %w", err)
		}
		defer dst.Close()
		sourceID, _, err := pg.DatabaseIdentity(runCtx, src)
		if err != nil {
			return fmt.Errorf("source identity: %w", err)
		}
		targetID, _, err := pg.DatabaseIdentity(runCtx, dst)
		if err != nil {
			return fmt.Errorf("destination identity: %w", err)
		}
		if sourceID.Instance == targetID.Instance || sourceID.Shard == targetID.Shard {
			return errors.New("reshard purge-fenced requires distinct initialized shards when -to-dsn is set")
		}
		opts.VerifyDestination = dst
	}
	rep, err := reshard.PurgeFenced(runCtx, src, slots, opts)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(a.stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(rep)
}

func (a *App) loadShardDSNMap(ctx context.Context, configPath, profile string) (map[int]string, error) {
	cfg, err := LoadConfig(LoadOptions{ConfigPath: configPath, ProfileOverride: profile}, a.reg)
	if err != nil {
		return nil, err
	}
	cs, err := openCatalogSources(ctx, cfg, a.reg)
	if err != nil {
		return nil, err
	}
	if cs.shards == nil {
		return nil, errors.New("sources.shards is not configured")
	}
	doc, err := cs.shards.Load(ctx)
	if err != nil {
		return nil, fmt.Errorf("load sources.shards: %w", err)
	}
	scfg, _, err := wiring.ParseShardConfig(doc.Single)
	if err != nil {
		return nil, err
	}
	out := make(map[int]string, len(scfg.Databases))
	for _, db := range scfg.Databases {
		out[db.ID] = db.DirectDSN
	}
	return out, nil
}
