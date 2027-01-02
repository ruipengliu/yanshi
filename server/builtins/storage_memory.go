package builtins

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type funcClock struct {
	now func() time.Time
}

func (f funcClock) Now() time.Time {
	if f.now != nil {
		return f.now()
	}
	return time.Now()
}

func clockFromOpenOptions(opts storage.OpenOptions) clock.Clock {
	if opts.Now != nil {
		return funcClock{now: opts.Now}
	}
	return clock.Real{}
}

// MemoryStorageProvider implements spi/storage.Provider using Yanshi's canonical
// spi/memstore engine for local development and deterministic testing.
type MemoryStorageProvider struct{}

var (
	_ storage.Provider  = MemoryStorageProvider{}
	_ storage.Diagnoser = MemoryStorageProvider{}
)

func (MemoryStorageProvider) Open(_ context.Context, _ spi.RawConfig, opts storage.OpenOptions) (storage.Backend, error) {
	return memstore.New(memstore.Options{
		Now:               opts.Now,
		EventBus:          opts.EventBus,
		CanRepairSnapshot: session.CanRepairDecodedSnapshot,
		Logger:            opts.Logger,
	}), nil
}

func (MemoryStorageProvider) Migrate(_ context.Context, _ spi.RawConfig, _ storage.OpenOptions, out io.Writer) error {
	if out != nil {
		_, _ = fmt.Fprintln(out, "memory storage requires no migrations")
	}
	return nil
}

func (MemoryStorageProvider) RotateOutboxEpoch(_ context.Context, _ spi.RawConfig, _ storage.OpenOptions, _ io.Writer) error {
	return fmt.Errorf("outbox rotate-epoch requires a durable storage backend (got %q)", "memory")
}

func (MemoryStorageProvider) Diagnose(_ context.Context, _ spi.RawConfig, _ storage.OpenOptions) []storage.DiagnosticItem {
	return []storage.DiagnosticItem{{
		Name:    "storage.memory",
		Status:  storage.DiagnosticPass,
		Summary: "in-memory storage active (non-durable, local development only)",
	}}
}
