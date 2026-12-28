package consent_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type blockingConsentStore struct {
	consent.Store
	entered chan struct{}
	release chan struct{}
	gets    atomic.Int32
}

func (s *blockingConsentStore) Get(ctx context.Context, bl, eu string, kind consent.Kind) (time.Time, error) {
	if s.gets.Add(1) == 1 && eu == "user-a" {
		close(s.entered)
		<-s.release
	}
	return s.Store.Get(ctx, bl, eu, kind)
}

func TestCacheInvalidateDoesNotRetryUnrelatedStripe(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	base := consent.NewMem()
	_ = base.Put(t.Context(), "bl", "user-a", consent.Kind("health"), clk.Now())
	store := &blockingConsentStore{Store: base, entered: make(chan struct{}), release: make(chan struct{})}
	cache := consent.NewCache(store, clk)

	errCh := make(chan error, 1)
	go func() {
		_, err := cache.Get(t.Context(), "bl", "user-a", consent.Kind("health"))
		errCh <- err
	}()
	<-store.entered
	// 选择与 user-a 不同分片的用户触发失效，user-a 在途读取不应被强制重试。
	for i := range 64 {
		cache.Invalidate("bl", fmt.Sprintf("other-%d", i))
	}
	close(store.release)
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	if got := store.gets.Load(); got != 1 {
		t.Fatalf("expected 1 Get without unrelated stripe retry, got %d", got)
	}
}
