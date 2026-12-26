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

// reshardCmd 执行固定槽位的停写迁移（排空、封存、校验后原子发布）。
func reshardCmd(args []string) error {
	fs := flag.NewFlagSet("reshard", flag.ExitOnError)
	fromDSN := fs.String("from-dsn", "", "源分片直连 PostgreSQL DSN")
	toDSN := fs.String("to-dsn", "", "目标分片直连 PostgreSQL DSN")
	slotsRaw := fs.String("slots", "", "待迁移槽位列表或闭区间，例如 0-127,256")
	targetShard := fs.Int("target-shard", 0, "目标分片编号（写入源库 slot_fences）")
	drainTimeout := fs.Duration("drain-timeout", 15*time.Second, "围栏后等待活跃租约排空的超时")
	dryRun := fs.Bool("dry-run", false, "仅扫描统计待迁移行数，不写入围栏或目标库")
	_ = fs.Parse(args)

	if *fromDSN == "" || *toDSN == "" || *slotsRaw == "" {
		return errors.New("reshard requires -from-dsn, -to-dsn and -slots")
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

	from, _, err := pg.DatabaseIdentity(ctx, src)
	if err != nil {
		return fmt.Errorf("read source identity: %w", err)
	}
	to, _, err := pg.DatabaseIdentity(ctx, dst)
	if err != nil {
		return fmt.Errorf("read destination identity: %w", err)
	}
	if from.Instance == to.Instance || from.Shard == to.Shard || to.Shard != *targetShard {
		return errors.New("reshard: source or destination identity mismatch")
	}
	rep, err := reshard.MoveSlots(ctx, src, dst, slots, reshard.Options{
		RequireEmpty: true,
		TargetShard:  *targetShard,
		DrainTimeout: *drainTimeout,
		DryRun:       *dryRun,
	})
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(rep)
}
