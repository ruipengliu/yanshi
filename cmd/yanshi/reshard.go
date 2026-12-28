package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/reshard"
)

// reshardCmd 执行固定槽位的受控迁移（支持在线 Pre-Copy 与增量切换），以及 purge-fenced 延迟清理。
func reshardCmd(args []string) error {
	if len(args) > 0 && args[0] == "purge-fenced" {
		return reshardPurgeFencedCmd(args[1:])
	}
	fs := flag.NewFlagSet("reshard", flag.ContinueOnError)
	fromDSN := fs.String("from-dsn", "", "源分片直连 PostgreSQL DSN")
	toDSN := fs.String("to-dsn", "", "目标分片直连 PostgreSQL DSN")
	slotsRaw := fs.String("slots", "", "待迁移槽位列表或闭区间，例如 0-127,256")
	targetShard := fs.Int("target-shard", -1, "目标分片编号（写入源库 slot_fences）")
	generation := fs.Int64("generation", 0, "预期的源槽位世代，初次为 0，同一操作重试保持不变")
	drainTimeout := fs.Duration("drain-timeout", 15*time.Second, "等待活跃租约和事务锁的超时")
	abortOnDrainTimeout := fs.Bool("abort-on-drain-timeout", false, "排空超时后自动回滚源端 draining 并清理目标预留")
	preCopy := fs.Bool("pre-copy", true, "先通过源库只读快照在线 Pre-Copy，再进入排空与增量切换，缩短写入停顿窗口")
	purgeSource := fs.Bool("purge-source", false, "切换成功后立即按外键逆序清理源分片已迁出槽位（默认保留 fenced 供后续 purge-fenced 清理）")
	dryRun := fs.Bool("dry-run", false, "预检两端归属和表结构并统计待迁移行数，不修改数据库")
	if err := parseFlags(fs, args); err != nil {
		return err
	}

	if *fromDSN == "" || *toDSN == "" || *slotsRaw == "" || *targetShard < 0 || *generation < 0 {
		return errors.New("reshard requires -from-dsn, -to-dsn, -slots, a non-negative -target-shard and generation")
	}
	slots, err := reshard.ParseSlotSpec(*slotsRaw)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	src, err := pg.OpenDirect(ctx, *fromDSN)
	if err != nil {
		return fmt.Errorf("connect source: %w", err)
	}
	defer src.Close()
	dst, err := pg.OpenDirect(ctx, *toDSN)
	if err != nil {
		return fmt.Errorf("connect target: %w", err)
	}
	defer dst.Close()

	sourceID, _, err := pg.DatabaseIdentity(ctx, src)
	if err != nil {
		return fmt.Errorf("source identity: %w", err)
	}
	targetID, _, err := pg.DatabaseIdentity(ctx, dst)
	if err != nil {
		return fmt.Errorf("destination identity: %w", err)
	}
	if sourceID.Instance == targetID.Instance || sourceID.Shard == targetID.Shard || targetID.Shard != *targetShard {
		return errors.New("reshard requires distinct initialized shards and a matching -target-shard")
	}
	rep, err := reshard.MoveSlots(ctx, src, dst, slots, reshard.Options{
		TargetShard:         *targetShard,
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
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(rep)
}

// reshardPurgeFencedCmd 安全清理源分片中已完成迁出并处于 fenced 状态的槽位数据，
// 可选连接目标分片校验新主已激活，适用于路由切换观察期后的空间回收与 GDPR 留存消除。
func reshardPurgeFencedCmd(args []string) error {
	fs := flag.NewFlagSet("reshard purge-fenced", flag.ContinueOnError)
	fromDSN := fs.String("from-dsn", "", "待清理的源分片直连 PostgreSQL DSN")
	toDSN := fs.String("to-dsn", "", "可选目标分片直连 PostgreSQL DSN（提供时核对目标槽位已激活且世代/批次匹配）")
	slotsRaw := fs.String("slots", "", "待清理的已封写槽位列表或闭区间，例如 0-127,256")
	moveID := fs.String("move-id", "", "可选预期迁槽批次 UUID")
	minGeneration := fs.Int64("min-generation", 0, "可选最小预期槽位世代")
	lockTimeout := fs.Duration("lock-timeout", 15*time.Second, "获取槽位排他锁的超时")
	dryRun := fs.Bool("dry-run", false, "仅安全核对并统计待清理行数，不删除数据")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if *fromDSN == "" || *slotsRaw == "" || *minGeneration < 0 {
		return errors.New("reshard purge-fenced requires -from-dsn, -slots and a non-negative -min-generation")
	}
	slots, err := reshard.ParseSlotSpec(*slotsRaw)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	src, err := pg.OpenDirect(ctx, *fromDSN)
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
	if *toDSN != "" {
		dst, err := pg.OpenDirect(ctx, *toDSN)
		if err != nil {
			return fmt.Errorf("connect destination: %w", err)
		}
		defer dst.Close()
		sourceID, _, err := pg.DatabaseIdentity(ctx, src)
		if err != nil {
			return fmt.Errorf("source identity: %w", err)
		}
		targetID, _, err := pg.DatabaseIdentity(ctx, dst)
		if err != nil {
			return fmt.Errorf("destination identity: %w", err)
		}
		if sourceID.Instance == targetID.Instance || sourceID.Shard == targetID.Shard {
			return errors.New("reshard purge-fenced requires distinct initialized shards when -to-dsn is set")
		}
		opts.VerifyDestination = dst
	}
	rep, err := reshard.PurgeFenced(ctx, src, slots, opts)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(rep)
}
