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
	"syscall"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/spi"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
	spistorage "github.com/ruipengliu/yanshi/spi/storage"
)

const (
	outboxUsageText = `usage:
  yanshi outbox rotate-epoch [-config yanshi.yaml] [-profile ...] -yes   在 PITR 恢复后、重新开放流量前轮转 outbox_stream 世代`
)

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

// MigrateConfig applies migrations for a resolved YAML v2 Config via the registered StorageProvider.
func (a *App) MigrateConfig(ctx context.Context, cfg *Config) error {
	if cfg == nil {
		return errors.New("migrate: config is required")
	}
	provider, ok := a.reg.StorageProvider(cfg.Strategies.Storage.Provider)
	if !ok {
		return fmt.Errorf("migrate: storage provider %q is not registered", cfg.Strategies.Storage.Provider)
	}
	shardsBytes, err := a.loadOptionalShardsBytes(ctx, cfg)
	if err != nil {
		return err
	}
	return provider.Migrate(ctx, cfg.Strategies.Storage.Config.AsRawConfig(), spistorage.OpenOptions{
		ShardsConfig: shardsBytes,
	}, a.stdout)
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
	provider, ok := a.reg.StorageProvider(cfg.Strategies.Storage.Provider)
	if !ok {
		return fmt.Errorf("outbox rotate-epoch: storage provider %q is not registered", cfg.Strategies.Storage.Provider)
	}
	shardsBytes, err := a.loadOptionalShardsBytes(ctx, cfg)
	if err != nil {
		return err
	}
	return provider.RotateOutboxEpoch(ctx, cfg.Strategies.Storage.Config.AsRawConfig(), spistorage.OpenOptions{
		ShardsConfig: shardsBytes,
	}, out)
}

// Reshard runs online Pre-Copy slot migration or purge-fenced cleanup via the registered StorageProvider.
func (a *App) Reshard(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] == "purge-fenced" {
		return a.reshardPurgeFencedCmd(ctx, args[1:])
	}
	fs := flag.NewFlagSet("reshard", flag.ContinueOnError)
	configPath := cli.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "可选 YAML v2 配置文件路径（用于按分片编号解析目标地址）")
	profile := fs.String("profile", "", "可选部署 Profile")
	fromShard := fs.Int("from-shard", -1, "源分片编号（配合 -config 从 sources.shards 解析）")
	toShard := fs.Int("to-shard", -1, "目标分片编号（配合 -config 从 sources.shards 解析）")
	fromDSN := cli.PrivateString(fs, "from-dsn", "", "源分片直连目标地址")
	toDSN := cli.PrivateString(fs, "to-dsn", "", "目标分片直连目标地址")
	slotsRaw := fs.String("slots", "", "待迁移槽位列表或闭区间，例如 0-127,256")
	targetShard := fs.Int("target-shard", -1, "目标分片编号（写入源库 slot_fences）")
	generation := fs.Int64("generation", 0, "预期的源槽位世代，初次为 0，同一操作重试保持不变")
	drainTimeout := fs.Duration("drain-timeout", 15*time.Second, "等待活跃租约和事务锁的超时")
	abortOnDrainTimeout := fs.Bool("abort-on-drain-timeout", false, "排空超时后自动回滚源端 draining 并清理目标预留")
	preCopy := fs.Bool("pre-copy", true, "先通过源库只读快照在线 Pre-Copy，再进入排空与增量切换，缩短写入停顿窗口")
	purgeSource := fs.Bool("purge-source", false, "切换成功后立即清理源分片已迁出槽位（默认保留 fenced 供后续 purge-fenced 清理）")
	dryRun := fs.Bool("dry-run", false, "预检两端归属并统计待迁移行数，不修改数据库")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}
	if *slotsRaw == "" || *generation < 0 {
		return errors.New("reshard requires -from-dsn/-from-shard, -to-dsn/-to-shard, -slots, a non-negative -target-shard and generation")
	}
	slots, err := spistorage.ParseSlotSpec(*slotsRaw)
	if err != nil {
		return err
	}
	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	resharder, err := a.openResharder(runCtx, *configPath, *profile)
	if err != nil {
		return err
	}
	rep, err := resharder.MoveSlots(runCtx, spistorage.MoveSlotsRequest{
		FromShard:           *fromShard,
		ToShard:             *toShard,
		FromTarget:          *fromDSN,
		ToTarget:            *toDSN,
		TargetShard:         *targetShard,
		Slots:               slots,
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
	if rep.Details != nil {
		return enc.Encode(rep.Details)
	}
	return enc.Encode(rep)
}

func (a *App) reshardPurgeFencedCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("reshard purge-fenced", flag.ContinueOnError)
	configPath := cli.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "可选 YAML v2 配置文件路径")
	profile := fs.String("profile", "", "可选部署 Profile")
	fromShard := fs.Int("from-shard", -1, "待清理的源分片编号（配合 -config 解析）")
	toShard := fs.Int("to-shard", -1, "可选目标分片编号（配合 -config 解析）")
	fromDSN := cli.PrivateString(fs, "from-dsn", "", "待清理的源分片直连目标地址")
	toDSN := cli.PrivateString(fs, "to-dsn", "", "可选目标分片直连目标地址")
	slotsRaw := fs.String("slots", "", "待清理的已封写槽位列表或闭区间，例如 0-127,256")
	moveID := fs.String("move-id", "", "可选预期迁槽批次 UUID")
	minGeneration := fs.Int64("min-generation", 0, "可选最小预期槽位世代")
	lockTimeout := fs.Duration("lock-timeout", 15*time.Second, "获取槽位排他锁的超时")
	dryRun := fs.Bool("dry-run", false, "仅安全核对并统计待清理行数，不删除数据")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}
	if *slotsRaw == "" || *minGeneration < 0 {
		return errors.New("reshard purge-fenced requires -from-dsn/-from-shard, -slots and a non-negative -min-generation")
	}
	slots, err := spistorage.ParseSlotSpec(*slotsRaw)
	if err != nil {
		return err
	}
	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	resharder, err := a.openResharder(runCtx, *configPath, *profile)
	if err != nil {
		return err
	}
	rep, err := resharder.PurgeFenced(runCtx, spistorage.PurgeFencedRequest{
		FromShard:      *fromShard,
		ToShard:        *toShard,
		FromTarget:     *fromDSN,
		ToTarget:       *toDSN,
		Slots:          slots,
		ExpectedMoveID: *moveID,
		MinGeneration:  *minGeneration,
		LockTimeout:    *lockTimeout,
		DryRun:         *dryRun,
	})
	if err != nil {
		return err
	}
	enc := json.NewEncoder(a.stdout)
	enc.SetIndent("", "  ")
	if rep.Details != nil {
		return enc.Encode(rep.Details)
	}
	return enc.Encode(rep)
}

func (a *App) openResharder(ctx context.Context, configPath, profile string) (spistorage.Resharder, error) {
	var (
		providerName = "postgres"
		rawCfg       spi.RawConfig
		shardsBytes  []byte
	)
	if configPath != "" || profile != "" {
		cfg, err := LoadConfig(LoadOptions{ConfigPath: configPath, ProfileOverride: profile}, a.reg)
		if err != nil {
			return nil, err
		}
		providerName = cfg.Strategies.Storage.Provider
		rawCfg = cfg.Strategies.Storage.Config.AsRawConfig()
		shardsBytes, err = a.loadOptionalShardsBytes(ctx, cfg)
		if err != nil {
			return nil, err
		}
	}
	provider, ok := a.reg.StorageProvider(providerName)
	if !ok {
		return nil, fmt.Errorf("reshard: storage provider %q is not registered", providerName)
	}
	return provider.Reshard(ctx, rawCfg, spistorage.OpenOptions{ShardsConfig: shardsBytes})
}

func (a *App) loadOptionalShardsBytes(ctx context.Context, cfg *Config) ([]byte, error) {
	cs, err := openCatalogSources(ctx, cfg, a.reg)
	if err != nil {
		return nil, err
	}
	if cs == nil || cs.shards == nil {
		return nil, nil
	}
	doc, err := cs.shards.Load(ctx)
	if err != nil && !errors.Is(err, spiconfig.ErrNotFound) {
		return nil, fmt.Errorf("load sources.shards: %w", err)
	}
	return doc.Single, nil
}
