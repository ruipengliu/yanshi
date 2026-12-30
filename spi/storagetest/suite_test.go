package storagetest_test

import (
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

func TestFakeNonPGDriverConformance(t *testing.T) {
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
		prov := storagetest.NewFakeProvider()
		backend, err := prov.Open(t.Context(), spi.EmptyRawConfig(), storage.OpenOptions{Now: nowFn})
		if err != nil {
			t.Fatalf("open fake backend: %v", err)
		}
		return storagetest.Harness{
			Backend: backend,
			Now:     nowFn,
			Advance: advance,
		}
	})
}
