package builtins

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/memstore/filestore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// FileStorageConfig configures the zero-dependency single-directory durable
// storage provider backed by spi/memstore's snapshot + CRC32C WAL journal.
type FileStorageConfig struct {
	Dir            string `yaml:"dir"`
	MigrateOnStart *bool  `yaml:"migrate_on_start,omitempty"`
}

func decodeFileStorageConfig(raw spi.RawConfig) (FileStorageConfig, error) {
	var cfg FileStorageConfig
	if err := raw.Decode(&cfg); err != nil {
		return FileStorageConfig{}, err
	}
	cfg.Dir = strings.TrimSpace(cfg.Dir)
	if cfg.Dir == "" {
		cfg.Dir = "data/state"
	}
	return cfg, nil
}

// FileStorageProvider implements spi/storage.Provider and storage.Diagnoser
// using spi/memstore's single-directory snapshot + CRC32C WAL engine.
type FileStorageProvider struct{}

var (
	_ storage.Provider  = FileStorageProvider{}
	_ storage.Diagnoser = FileStorageProvider{}
)

func (FileStorageProvider) Open(ctx context.Context, raw spi.RawConfig, opts storage.OpenOptions) (storage.Backend, error) {
	cfg, err := decodeFileStorageConfig(raw)
	if err != nil {
		return nil, err
	}
	migrateOnStart := !bool(opts.Production)
	if cfg.MigrateOnStart != nil {
		migrateOnStart = *cfg.MigrateOnStart
	}
	return filestore.OpenDir(ctx, cfg.Dir, migrateOnStart, filestore.Options{
		Options: memstore.Options{
			Now:               opts.Now,
			EventBus:          opts.EventBus,
			CanRepairSnapshot: session.CanRepairDecodedSnapshot,
			Logger:            opts.Logger,
		},
	})
}

func (FileStorageProvider) Migrate(ctx context.Context, raw spi.RawConfig, opts storage.OpenOptions, out io.Writer) error {
	cfg, err := decodeFileStorageConfig(raw)
	if err != nil {
		return err
	}
	applied, err := filestore.MigrateDir(ctx, cfg.Dir, filestore.Options{
		Options: memstore.Options{
			Now:               opts.Now,
			CanRepairSnapshot: session.CanRepairDecodedSnapshot,
		},
	})
	if err != nil {
		return err
	}
	if out != nil {
		if applied > 0 {
			_, _ = fmt.Fprintf(out, "applied %d migration(s)\n", applied)
		} else {
			_, _ = fmt.Fprintln(out, "file storage schema up to date")
		}
	}
	return nil
}

func (FileStorageProvider) RotateOutboxEpoch(ctx context.Context, raw spi.RawConfig, opts storage.OpenOptions, out io.Writer) error {
	cfg, err := decodeFileStorageConfig(raw)
	if err != nil {
		return err
	}
	if err := filestore.RotateOutboxEpochDir(ctx, cfg.Dir, filestore.Options{
		Options: memstore.Options{
			Now:               opts.Now,
			CanRepairSnapshot: session.CanRepairDecodedSnapshot,
		},
	}); err != nil {
		return err
	}
	if out != nil {
		_, err = fmt.Fprintln(out, "outbox epoch rotated")
		return err
	}
	return nil
}

func (FileStorageProvider) Diagnose(ctx context.Context, raw spi.RawConfig, _ storage.OpenOptions) []storage.DiagnosticItem {
	cfg, err := decodeFileStorageConfig(raw)
	if err != nil {
		return []storage.DiagnosticItem{{
			Name:    "storage.file.config",
			Status:  storage.DiagnosticFail,
			Summary: "invalid file storage configuration",
		}}
	}
	return filestore.DiagnoseDir(ctx, cfg.Dir)
}
