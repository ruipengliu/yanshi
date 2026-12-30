package builtins

import (
	"context"
	"fmt"
	"io"

	"github.com/ruipengliu/yanshi/internal/extensions/a2a"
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
	return &memoryBackend{
		stores: stores,
		clk:    clk,
		claims: a2a.AsSPIClaimStore(&a2a.MemStore{}, nil),
	}, nil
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

func (MemoryStorageProvider) Reshard(_ context.Context, _ spi.RawConfig, _ storage.OpenOptions) (storage.Resharder, error) {
	return nil, storage.ErrUnsupported
}

func (MemoryStorageProvider) OpenClaimStore(_ context.Context, _ spi.RawConfig, _ storage.ClaimStoreOptions) (storage.ClaimStore, error) {
	return a2a.AsSPIClaimStore(&a2a.MemStore{}, nil), nil
}

type memoryBackend struct {
	stores wiring.Stores
	clk    clock.Clock
	claims storage.ClaimStore
}

func (b *memoryBackend) Close() error                  { return nil }
func (b *memoryBackend) Health() storage.HealthChecker { return storage.StaticHealth{} }
func (b *memoryBackend) EventBus() eventbus.Bus        { return b.stores.EventBus }
func (b *memoryBackend) ShardCount() int               { return b.stores.ShardCount() }
func (b *memoryBackend) RoutingDigest() string         { return "" }
func (b *memoryBackend) IsUnavailable(error) bool      { return false }
func (b *memoryBackend) WiringStores() wiring.Stores   { return b.stores }
func (b *memoryBackend) CoreStores() storage.CoreStores {
	return wrapCoreStores(b.stores, b.clk, nil, b.claims)
}
func (b *memoryBackend) SwapShards([]byte) (string, string, error) { return "", "", nil }
