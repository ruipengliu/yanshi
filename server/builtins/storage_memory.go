package builtins

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// MemoryStorageProvider implements spi/storage.Provider using Yanshi's built-in
// in-memory stores for local development and deterministic testing.
type MemoryStorageProvider struct{}

func (MemoryStorageProvider) Open(_ context.Context, _ spi.RawConfig, opts storage.OpenOptions) (storage.Backend, error) {
	clk := clockFromOpenOptions(opts)
	stores := wiring.Memory(clk)
	if opts.EventBus != nil {
		stores.EventBus = opts.EventBus
	}
	return &memoryBackend{stores: stores}, nil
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

type memoryBackend struct {
	stores wiring.Stores
}

func (b *memoryBackend) Close() error                   { return nil }
func (b *memoryBackend) Health() storage.HealthChecker  { return storage.StaticHealth{} }
func (b *memoryBackend) EventBus() eventbus.Bus         { return b.stores.EventBus }
func (b *memoryBackend) IsUnavailable(error) bool       { return false }
func (b *memoryBackend) CoreStores() storage.CoreStores { return b.stores.CoreStores() }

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
