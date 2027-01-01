package storagetest

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// FakeProvider is a lightweight test fixture wrapping spi/memstore with
// migration, epoch-rotation, and health-toggle controls.
type FakeProvider struct {
	mu             sync.Mutex
	MigrationsRun  int
	EpochRotations int
	LastBackend    *FakeBackend
	ForceUnhealthy atomic.Bool
}

// NewFakeProvider creates a standalone non-PG reference StorageProvider.
func NewFakeProvider() *FakeProvider { return &FakeProvider{} }

func (p *FakeProvider) Open(_ context.Context, _ spi.RawConfig, opts storage.OpenOptions) (storage.Backend, error) {
	eng := memstore.New(memstore.Options{
		Now:      opts.Now,
		EventBus: opts.EventBus,
	})
	b := &FakeBackend{provider: p, engine: eng}
	p.mu.Lock()
	p.LastBackend = b
	p.mu.Unlock()
	return b, nil
}

func (p *FakeProvider) Migrate(_ context.Context, _ spi.RawConfig, _ storage.OpenOptions, out io.Writer) error {
	p.mu.Lock()
	p.MigrationsRun++
	n := p.MigrationsRun
	p.mu.Unlock()
	if out != nil {
		_, _ = fmt.Fprintf(out, "fake-nonpg migrated (run %d)\n", n)
	}
	return nil
}

func (p *FakeProvider) RotateOutboxEpoch(ctx context.Context, _ spi.RawConfig, _ storage.OpenOptions, out io.Writer) error {
	p.mu.Lock()
	p.EpochRotations++
	b := p.LastBackend
	p.mu.Unlock()
	if b != nil {
		if err := b.engine.CoreStores().Outbox.RotateEpoch(ctx); err != nil {
			return err
		}
	}
	if out != nil {
		_, _ = fmt.Fprintln(out, "fake-nonpg outbox epoch rotated")
	}
	return nil
}

// FakeBackend is the runtime backend opened by FakeProvider.
type FakeBackend struct {
	provider *FakeProvider
	engine   *memstore.Engine
}

func (b *FakeBackend) Close() error                   { return b.engine.Close() }
func (b *FakeBackend) EventBus() eventbus.Bus         { return b.engine.EventBus() }
func (b *FakeBackend) IsUnavailable(err error) bool   { return b.engine.IsUnavailable(err) }
func (b *FakeBackend) CoreStores() storage.CoreStores { return b.engine.CoreStores() }

func (b *FakeBackend) Health() storage.HealthChecker { return b }

func (b *FakeBackend) CheckHealth(context.Context, map[spi.Role]bool) storage.HealthReport {
	if b.provider != nil && b.provider.ForceUnhealthy.Load() {
		return storage.HealthReport{Ready: false, Err: spi.NewError("storage_unavailable", "fake backend unhealthy", nil)}
	}
	return storage.HealthReport{Ready: true}
}
