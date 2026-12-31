package effect

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func populatedTx(n int) *MemTx {
	_, _, tx := NewMemWithTx(clock.Real{}, nil)
	for i := range n {
		id := strconv.Itoa(i)
		key := Key{SessionID: "s", EffectID: id}
		tx.effects.effects[key] = Effect{Key: key, AuthorizationEpoch: 1}
		tx.effects.receipts[key] = map[string]Receipt{"previous": {DispatchEpoch: 1}}
		tx.proposals.receipts[[2]string{"s", id}] = ProposalReceipt{SessionID: "s", ProposalID: id, ProposalDigest: "first"}
	}
	return tx
}

func changeOne(ctx context.Context, tx *MemTx) error {
	_, err := tx.effects.Update(ctx, Key{SessionID: "s", EffectID: "0"}, func(e *Effect, _ PutReceipt) error {
		e.AuthorizationEpoch++
		return nil
	})
	return err
}

func TestMemTxRollbackRestoresFirstVersion(t *testing.T) {
	ctx := t.Context()
	for _, panicOnExit := range []bool{false, true} {
		tx := populatedTx(2)
		expected := populatedTx(2)
		fail := errors.New("rollback")
		var stale context.Context
		attempt := func(ctx context.Context) error {
			stale = ctx
			if err := changeOne(ctx, tx); err != nil {
				return err
			}
			if err := changeOne(ctx, tx); err != nil {
				return err
			}
			if _, err := tx.effects.Update(ctx, Key{SessionID: "s", EffectID: "0"}, func(_ *Effect, put PutReceipt) error {
				_, err := put("new", Receipt{DispatchEpoch: 2}, time.Time{})
				return err
			}); err != nil {
				return err
			}
			if err := tx.effects.DeleteSession(ctx, "s"); err != nil {
				return err
			}
			if err := tx.proposals.DeleteSession(ctx, "s"); err != nil {
				return err
			}
			for _, id := range []string{"0", "new"} {
				if err := tx.effects.Insert(ctx, Effect{Key: Key{SessionID: "s", EffectID: id}}); err != nil {
					return err
				}
				if _, err := tx.proposals.PutProposalReceipt(ctx, ProposalReceipt{SessionID: "s", ProposalID: id, ProposalDigest: "second"}); err != nil {
					return err
				}
			}
			if panicOnExit {
				panic(fail)
			}
			return fail
		}
		if panicOnExit {
			func() {
				defer func() {
					rec, _ := recover().(error)
					if !errors.Is(rec, fail) {
						t.Fatal("missing rollback panic")
					}
				}()
				_ = tx.Run(ctx, "s", attempt)
			}()
		} else if err := tx.Run(ctx, "s", attempt); !errors.Is(err, fail) {
			t.Fatal(err)
		}
		if !maps.Equal(tx.effects.effects, expected.effects.effects) ||
			!maps.EqualFunc(tx.effects.receipts, expected.effects.receipts, maps.Equal[map[string]Receipt, map[string]Receipt]) ||
			!maps.EqualFunc(tx.proposals.receipts, expected.proposals.receipts, func(a, b ProposalReceipt) bool { return a.ProposalDigest == b.ProposalDigest }) {
			t.Fatal("effect, receipt or proposal did not roll back")
		}
		if err := changeOne(stale, tx); !errors.Is(err, ErrInvalid) {
			t.Fatalf("expired transaction context allowed a write: %v", err)
		}
		if err := tx.Run(ctx, "s", func(ctx context.Context) error { return changeOne(ctx, tx) }); err != nil {
			t.Fatal(err)
		}
		if tx.effects.effects[Key{SessionID: "s", EffectID: "0"}].AuthorizationEpoch != 2 {
			t.Fatal("commit did not persist")
		}
	}
}

func TestMemTxOnlyBacksUpTouchedRows(t *testing.T) {
	tx := populatedTx(1000)
	allocs := testing.AllocsPerRun(10, func() {
		if err := tx.Run(t.Context(), "s", func(ctx context.Context) error { return changeOne(ctx, tx) }); err != nil {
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
				tx := populatedTx(n)
				ctx := b.Context()
				run := func(ctx context.Context) error {
					if writes {
						return changeOne(ctx, tx)
					}
					_, err := tx.effects.Get(ctx, Key{SessionID: "s", EffectID: "0"})
					return err
				}
				b.ReportAllocs()
				for b.Loop() {
					if err := tx.Run(ctx, "s", run); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
