package builtins

import (
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

func TestBuiltinMemoryStorageConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storagetest.Harness {
		var mu sync.Mutex
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
		backend, err := (MemoryStorageProvider{}).Open(t.Context(), spi.EmptyRawConfig(), storage.OpenOptions{
			Now: nowFn,
		})
		if err != nil {
			t.Fatalf("open builtin memory backend: %v", err)
		}
		return storagetest.Harness{
			Backend: backend,
			Now:     nowFn,
			Advance: advance,
		}
	})
}

func TestBuiltinPostgresStorageConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storagetest.Harness {
		pool, notifier := pgtest.Fresh(t)
		clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		stores := pgwiring.Postgres(pool, notifier, clk)
		backend := &postgresBackend{
			stores:   stores,
			clk:      clk,
			pool:     pool,
			notifier: notifier,
		}
		return storagetest.Harness{
			Backend: &pgConformanceBackend{
				postgresBackend: backend,
				claims:          a2a.AsSPIClaimStore(&a2a.MemStore{}, nil),
			},
			Now:     clk.Now,
			Advance: clk.Advance,
		}
	})
}

type pgConformanceBackend struct {
	*postgresBackend
	claims storage.ClaimStore
}

func (b *pgConformanceBackend) CoreStores() storage.CoreStores {
	return wrapCoreStores(b.stores, b.clk, nil, b.claims)
}
