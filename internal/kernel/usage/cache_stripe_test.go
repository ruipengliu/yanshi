package usage_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type blockingTierStore struct {
	usage.TierStore
	entered chan struct{}
	release chan struct{}
	gets    atomic.Int32
}

func (s *blockingTierStore) Get(ctx context.Context, bl, eu string) (string, error) {
	if s.gets.Add(1) == 1 && eu == "user-a" {
		close(s.entered)
		<-s.release
	}
	return s.TierStore.Get(ctx, bl, eu)
}

func TestTierCacheInvalidateDoesNotRetryUnrelatedStripe(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	base := usage.NewMemTiers()
	_ = base.Put(t.Context(), "bl", "user-a", "pro", clk.Now())
	store := &blockingTierStore{TierStore: base, entered: make(chan struct{}), release: make(chan struct{})}
	cache := usage.NewTierCache(store, clk)

	errCh := make(chan error, 1)
	go func() {
		_, err := cache.Get(t.Context(), "bl", "user-a")
		errCh <- err
	}()
	<-store.entered
	// 仅失效极少数其他用户，确保不会像全局世代一样必定打断 user-a。
	cache.Invalidate("bl", "other-user-unrelated-1")
	close(store.release)
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	if got := store.gets.Load(); got != 1 {
		t.Fatalf("expected 1 Get without unrelated stripe retry, got %d", got)
	}
}

func TestSpentCacheBoundedSize(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	mem := usage.NewMem()
	cache := usage.NewSpentCache(mem, time.Minute, clk)
	from := clk.Now()
	to := from.Add(time.Hour)
	for i := range 4200 {
		clk.Advance(time.Millisecond)
		if _, err := cache.Spent(t.Context(), "bl", fmt.Sprintf("u-%d", i), from, to); err != nil {
			t.Fatal(err)
		}
	}
	// 最新写入的条目应仍命中缓存。
	if _, err := cache.Spent(t.Context(), "bl", "u-4199", from, to); err != nil {
		t.Fatal(err)
	}
}
