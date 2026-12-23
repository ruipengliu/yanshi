// Package budgettest 为每种后端校验树预算的原子性与状态迁移。
package budgettest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/usage"
)

func Run(t *testing.T, newStore func(*testing.T) usage.BudgetStore) {
	t.Helper()
	ctx := context.Background()
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	k := usage.BudgetKey{BusinessLine: "bl", EndUser: "eu", RootExecID: "root"}
	const root, child = "ses_v1_000_000_root", "ses_v1_000_000_child"
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	request := func(id, dim string, amount int64) usage.BudgetReserveRequest {
		return usage.BudgetReserveRequest{
			BudgetReservationKey: usage.BudgetReservationKey{BudgetKey: k, EffectID: id, Dimension: dim},
			SessionID:            child, Amount: amount, At: at,
		}
	}
	t.Run("recovery", func(t *testing.T) {
		s := newStore(t)
		must(t, s.InitBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID, root, map[string]int64{"calls": 2}, at))
		a, b := request("a", "calls", 1), request("b", "calls", 1)
		a.Origin = usage.BudgetOrigin{ExecID: "e", ExecEpoch: 2, StateRev: 1, ReceiptID: "p", Digest: "d"}
		_, err := s.ReserveBatch(ctx, []usage.BudgetReserveRequest{a, b})
		must(t, err)
		changed := a
		changed.Origin.ExecEpoch++
		if _, err := s.Reserve(ctx, changed); !errors.Is(err, usage.ErrBudgetConflict) {
			t.Fatalf("changed origin: %v", err)
		}
		claim := func(now time.Time, want string) {
			t.Helper()
			rows, err := s.ClaimBudgetChecks(ctx, now, 1)
			must(t, err)
			if want == "" && len(rows) == 0 {
				return
			}
			if len(rows) != 1 || rows[0].EffectID != want || want == "a" && rows[0].Origin != a.Origin {
				t.Fatalf("claim=%+v want %q", rows, want)
			}
		}
		claim(at, "a")
		claim(at, "b")
		claim(at, "")
		_, err = s.MarkUnknown(ctx, a.BudgetReservationKey, at)
		must(t, err)
		_, err = s.ReleaseUnstarted(ctx, b.BudgetReservationKey, at)
		must(t, err)
		rows, err := s.OpenReservations(ctx, k)
		if err != nil || len(rows) != 1 || rows[0].State != usage.BudgetUnknownHeld || rows[0].Origin != a.Origin {
			t.Fatalf("open=%+v err=%v", rows, err)
		}
		claim(at.Add(usage.BudgetCheckInterval), "a")
		_, err = s.Settle(ctx, a.BudgetReservationKey, 1, at)
		must(t, err)
		claim(at.Add(time.Hour), "")
	})
	t.Run("accounting", func(t *testing.T) {
		s := newStore(t)
		init := func(limits map[string]int64) error {
			return s.InitBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID, root, limits, at)
		}
		must(t, init(map[string]int64{"calls": 10, "tokens": 5}))
		must(t, init(map[string]int64{"calls": 10, "tokens": 5}))
		if err := init(map[string]int64{"calls": 20}); !errors.Is(err, usage.ErrBudgetConflict) {
			t.Fatalf("different limits: %v", err)
		}
		r := request("effect", "calls", 8)
		if _, err := s.ReserveBatch(ctx, []usage.BudgetReserveRequest{r, request("effect", "tokens", 6)}); !errors.Is(err, usage.ErrBudgetExceeded) {
			t.Fatalf("over-limit batch: %v", err)
		}
		if _, err := s.GetReservation(ctx, r.BudgetReservationKey); !errors.Is(err, usage.ErrBudgetNotFound) {
			t.Fatalf("partial reservation survived: %v", err)
		}
		check := func(reserved, consumed int64) {
			t.Helper()
			b, err := s.GetBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID)
			if err != nil || b.Reserved["calls"] != reserved || b.Consumed["calls"] != consumed {
				t.Fatalf("budget = %+v, %v; want reserved %d and consumed %d", b, err, reserved, consumed)
			}
		}
		first, err := s.Reserve(ctx, r)
		must(t, err)
		second, err := s.Reserve(ctx, r)
		must(t, err)
		if first != second || second.State != usage.BudgetReserved {
			t.Fatalf("replayed reserve = %+v; original = %+v", second, first)
		}
		conflicting := r
		conflicting.Amount++
		if _, err := s.Reserve(ctx, conflicting); !errors.Is(err, usage.ErrBudgetConflict) {
			t.Fatalf("changed amount: %v", err)
		}
		for range 2 {
			hold, err := s.MarkUnknown(ctx, r.BudgetReservationKey, at)
			must(t, err)
			if hold.State != usage.BudgetUnknownHeld {
				t.Fatalf("mark unknown = %+v", hold)
			}
		}
		if _, err := s.ReleaseUnstarted(ctx, r.BudgetReservationKey, at); !errors.Is(err, usage.ErrBudgetTransition) {
			t.Fatalf("unknown refunded: %v", err)
		}
		check(8, 0)
		for range 2 {
			_, err := s.Settle(ctx, r.BudgetReservationKey, 4, at)
			must(t, err)
		}
		if _, err := s.Settle(ctx, r.BudgetReservationKey, 5, at); !errors.Is(err, usage.ErrBudgetConflict) {
			t.Fatalf("replayed changed settlement: %v", err)
		}
		check(0, 4)
		other := request("cancelled", "calls", 6)
		_, err = s.Reserve(ctx, other)
		must(t, err)
		for range 2 {
			_, err := s.ReleaseUnstarted(ctx, other.BudgetReservationKey, at)
			must(t, err)
		}
		if _, err := s.Settle(ctx, other.BudgetReservationKey, 1, at); !errors.Is(err, usage.ErrBudgetTransition) {
			t.Fatalf("settled released reservation: %v", err)
		}
		unknown := request("unknown", "calls", 6)
		_, err = s.Reserve(ctx, unknown)
		must(t, err)
		_, err = s.MarkUnknown(ctx, unknown.BudgetReservationKey, at)
		must(t, err)
		must(t, s.DeleteSessionForEndUser(ctx, k.EndUser, child))
		if exists, err := s.HasSessionForEndUser(ctx, k.EndUser, child); exists || err != nil {
			t.Fatalf("child residue = %v, %v", exists, err)
		}
		check(6, 4)
		if rows, err := s.ClaimBudgetChecks(ctx, at.Add(time.Hour), 10); err != nil || len(rows) != 0 {
			t.Fatalf("deleted child still queued: %+v, %v", rows, err)
		}
		must(t, s.DeleteSessionForEndUser(ctx, k.EndUser, root))
		if exists, err := s.HasEndUser(ctx, k.BusinessLine, k.EndUser); exists || err != nil {
			t.Fatalf("root residue = %v, %v", exists, err)
		}
	})
	t.Run("concurrent admission", func(t *testing.T) {
		s := newStore(t)
		must(t, s.InitBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID, root, map[string]int64{"calls": 23}, at))
		var wg sync.WaitGroup
		var admitted atomic.Int64
		start := make(chan struct{})
		for i := range 24 {
			wg.Go(func() {
				<-start
				_, err := s.Reserve(ctx, request(fmt.Sprintf("effect-%d", i), "calls", 4))
				if err == nil {
					admitted.Add(1)
				} else if !errors.Is(err, usage.ErrBudgetExceeded) {
					t.Error(err)
				}
			})
		}
		close(start)
		wg.Wait()
		b, err := s.GetBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID)
		if err != nil || admitted.Load() != 5 || b.Reserved["calls"] != 20 {
			t.Fatalf("budget = %+v, admitted %d, err %v", b, admitted.Load(), err)
		}
		must(t, s.DeleteEndUser(ctx, k.BusinessLine, k.EndUser))
		if exists, err := s.HasSessionForEndUser(ctx, k.EndUser, child); exists || err != nil {
			t.Fatalf("account residue = %v, %v", exists, err)
		}
	})
}
