package app

import (
	"context"
	"testing"

	"yanshi/internal/shard"
	"yanshi/internal/usage"
)

type benchTiers struct{ usage.TierStore }

func (benchTiers) Get(context.Context, string, string) (string, error) { return "tier", nil }
func (benchTiers) Delete(context.Context, string, string) error        { return nil }

func BenchmarkRoutedOnline(b *testing.B) {
	r := &storeRouter{locator: shard.DefaultLocator(), fanout: FanoutOptions{}.defaults(), stores: map[int]*Stores{0: {Tiers: benchTiers{}}}}
	tiers := routedTiers{r}
	b.Run("Get", func(b *testing.B) {
		for b.Loop() {
			if tier, err := tiers.Get(b.Context(), "bl", "user"); err != nil || tier != "tier" {
				b.Fatal(tier, err)
			}
		}
	})
	b.Run("Delete", func(b *testing.B) {
		for b.Loop() {
			if err := tiers.Delete(b.Context(), "bl", "user"); err != nil {
				b.Fatal(err)
			}
		}
	})
}
