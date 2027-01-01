package memstore_test

import (
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

func TestMemstoreConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storagetest.Harness {
		var mu sync.Mutex
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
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
		eng := memstore.New(memstore.Options{Now: nowFn})
		return storagetest.Harness{Backend: eng, Now: nowFn, Advance: advance}
	})
}
