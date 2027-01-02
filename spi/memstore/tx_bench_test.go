package memstore_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func populatedEngine(tb testing.TB, n int) storage.CoreStores {
	tb.Helper()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	stores := memstore.New(memstore.Options{Now: func() time.Time { return now }}).CoreStores()
	ctx := tb.Context()
	for i := range n {
		id := strconv.Itoa(i)
		key := storage.Key{SessionID: "s", EffectID: id}
		if err := stores.Effects.Insert(ctx, storage.Effect{
			Key:              key,
			ExecID:           "exec-1",
			AdapterID:        "a",
			DispatchStage:    storage.EffectReady,
			OutcomeKnowledge: storage.EffectPending,
			CreatedAt:        now,
			UpdatedAt:        now,
		}); err != nil {
			tb.Fatal(err)
		}
		if _, err := stores.Effects.Update(ctx, key, func(_ *storage.Effect, put storage.PutEffectReceipt) error {
			_, err := put("r-"+id, storage.EffectReceipt{Outcome: storage.EffectSucceeded}, now)
			return err
		}); err != nil {
			tb.Fatal(err)
		}
	}
	return stores
}

func changeOneEffect(ctx context.Context, stores storage.CoreStores) error {
	_, err := stores.SessionTx.Transact(ctx, storage.Scope{SessionID: "s"}, func(ctx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
		if _, err := view.GetEffect(ctx, "0"); err != nil {
			return storage.SessionCommit{}, err
		}
		return storage.SessionCommit{
			Effects: []storage.EffectMutation{{
				EffectID: "0",
				Apply: func(row *storage.Effect, _ storage.PutEffectReceipt) error {
					row.DeliveryNo++
					return nil
				},
			}},
		}, nil
	})
	return err
}

func TestMemTxOnlyBacksUpTouchedRows(t *testing.T) {
	stores := populatedEngine(t, 1000)
	allocs := testing.AllocsPerRun(10, func() {
		if err := changeOneEffect(t.Context(), stores); err != nil {
			t.Fatal(err)
		}
	})
	// 每条旧动作都有一张回执。复制全部回执将至少分配一千次。
	if allocs > 64 {
		t.Fatalf("single update allocated %.0f objects", allocs)
	}
}

func BenchmarkMemTx(b *testing.B) {
	for _, n := range []int{100, 10000} {
		for _, writes := range []bool{false, true} {
			b.Run(fmt.Sprintf("rows=%d/write=%t", n, writes), func(b *testing.B) {
				stores := populatedEngine(b, n)
				ctx := b.Context()
				b.ReportAllocs()
				for b.Loop() {
					if writes {
						if err := changeOneEffect(ctx, stores); err != nil {
							b.Fatal(err)
						}
						continue
					}
					if _, err := stores.SessionTx.Transact(ctx, storage.Scope{SessionID: "s"}, func(ctx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
						_, err := view.GetEffect(ctx, "0")
						return storage.SessionCommit{}, err
					}); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
