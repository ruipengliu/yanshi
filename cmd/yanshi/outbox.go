package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

const outboxUsageText = `usage:
  yanshi outbox rotate-epoch [flags]   在 PITR 恢复后、重新开放流量前轮转 outbox_stream 世代`

func loadOutboxTokens(path string) (*outbox.TokenCodec, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // G703: operator-supplied CLI config path
	if err != nil {
		return nil, fmt.Errorf("read outbox key file: %w", err)
	}
	var config outbox.TokenConfig
	if err := json.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("invalid outbox key file")
	}
	return outbox.NewTokenCodec(config)
}

func outboxCmd(args []string) error {
	if len(args) == 0 {
		return errors.New("outbox requires a subcommand (rotate-epoch)")
	}
	switch args[0] {
	case "-h", "--help", "help":
		_, _ = fmt.Fprintln(os.Stdout, outboxUsageText)
		return nil
	case "rotate-epoch":
		return outboxRotateEpochCmd(args[1:], os.Stdout)
	default:
		return fmt.Errorf("unknown outbox subcommand %q (rotate-epoch)", args[0])
	}
}

func outboxRotateEpochCmd(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("outbox rotate-epoch", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	shards := cli.PrivateString(fs, "shards", os.Getenv("YANSHI_SHARDS"), "分片部署配置 JSON（按 DirectDSN 逐片轮转）")
	dsn := cli.PrivateString(fs, "pg-dsn", cli.EnvOr("YANSHI_PG_LISTEN_DSN", os.Getenv("YANSHI_PG_DSN")), "单库直连 PostgreSQL DSN")
	yes := fs.Bool("yes", false, "确认轮转 outbox_stream 世代（会使既有消费游标失效，仅在 PITR 恢复后执行）")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected argument: outbox rotate-epoch accepts flags only")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return rotateOutboxEpoch(ctx, *shards, *dsn, *yes, out)
}

func rotateOutboxEpoch(ctx context.Context, shardsPath, dsn string, confirmed bool, out io.Writer) error {
	if !confirmed {
		return errors.New("outbox rotate-epoch invalidates all consumer cursors; re-run with -yes after PITR recovery and before reopening traffic")
	}
	if shardsPath != "" && dsn != "" {
		return errors.New("outbox rotate-epoch accepts either -shards or -pg-dsn, not both")
	}
	if shardsPath == "" && dsn == "" {
		return errors.New("outbox rotate-epoch requires -pg-dsn or -shards")
	}
	if shardsPath != "" {
		data, err := os.ReadFile(filepath.Clean(shardsPath)) //nolint:gosec // G703: operator-supplied CLI config path
		if err != nil {
			return err
		}
		cfg, locator, err := wiring.ParseShardConfig(data)
		if err != nil {
			return err
		}
		byID := make(map[int]wiring.ShardDatabase, len(cfg.Databases))
		for _, db := range cfg.Databases {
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
