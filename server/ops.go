package server

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/ruipengliu/yanshi/internal/platform/cliflags"
	"github.com/ruipengliu/yanshi/spi"
	spistorage "github.com/ruipengliu/yanshi/spi/storage"
)

const (
	outboxUsageText = `usage:
  yanshi outbox rotate-epoch [-config yanshi.yaml] [-profile ...] -yes   在 PITR 恢复后、重新开放流量前轮转 outbox_stream 世代`
)

// Migrate applies pending storage migrations using YAML v1 -config / -profile.
func (a *App) Migrate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	configPath := cliflags.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "YAML v1 配置文件路径")
	profile := fs.String("profile", "", "覆盖配置中的部署 Profile")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: migrate accepts flags only", ErrInvalidFlags)
	}
	cfg, err := LoadConfig(LoadOptions{ConfigPath: *configPath, ProfileOverride: *profile}, a.reg)
	if err != nil {
		return err
	}
	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	return a.MigrateConfig(runCtx, cfg)
}

func startSecretsLifecycle(ctx context.Context, store any) (func(), error) {
	if starter, ok := store.(spi.Starter); ok {
		if err := starter.Start(ctx); err != nil {
			return nil, err
		}
	}
	if closer, ok := store.(spi.Closer); ok {
		return func() { _ = closer.Close(context.WithoutCancel(ctx)) }, nil
	}
	return func() {}, nil
}

// MigrateConfig applies migrations for a resolved YAML v1 Config via the registered StorageProvider.
func (a *App) MigrateConfig(ctx context.Context, cfg *Config) error {
	if cfg == nil {
		return errors.New("migrate: config is required")
	}
	provider, ok := Storage.Lookup(a.reg, cfg.Strategies.Storage.Provider)
	if !ok {
		return fmt.Errorf("migrate: storage provider %q is not registered", cfg.Strategies.Storage.Provider)
	}
	roles, _ := ParseRoleSet(cfg.Roles)
	secretsStore, err := openSecretsStore(ctx, a.reg, cfg, roles, nil)
	if err != nil {
		return err
	}
	closeSecrets, err := startSecretsLifecycle(ctx, secretsStore)
	if err != nil {
		return err
	}
	defer closeSecrets()
	return provider.Migrate(ctx, cfg.Strategies.Storage.Config.AsRawConfig(), spistorage.OpenOptions{
		Secrets:    secretsStore,
		Production: spi.ProductionMode(cfg.IsProduction()),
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
	configPath := cliflags.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "YAML v1 配置文件路径")
	profile := fs.String("profile", "", "覆盖配置中的部署 Profile")
	yes := fs.Bool("yes", false, "确认轮转 outbox_stream 世代（会使既有消费游标失效，仅在 PITR 恢复后执行）")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: outbox rotate-epoch accepts flags only", ErrInvalidFlags)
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
	provider, ok := Storage.Lookup(a.reg, cfg.Strategies.Storage.Provider)
	if !ok {
		return fmt.Errorf("outbox rotate-epoch: storage provider %q is not registered", cfg.Strategies.Storage.Provider)
	}
	roles, _ := ParseRoleSet(cfg.Roles)
	secretsStore, err := openSecretsStore(ctx, a.reg, cfg, roles, nil)
	if err != nil {
		return err
	}
	closeSecrets, err := startSecretsLifecycle(ctx, secretsStore)
	if err != nil {
		return err
	}
	defer closeSecrets()
	return provider.RotateOutboxEpoch(ctx, cfg.Strategies.Storage.Config.AsRawConfig(), spistorage.OpenOptions{
		Secrets:    secretsStore,
		Production: spi.ProductionMode(cfg.IsProduction()),
	}, out)
}
