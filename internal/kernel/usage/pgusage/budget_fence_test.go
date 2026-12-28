package pgusage_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/usage/pgusage"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestClaimBudgetChecksSkipsFencedSlot(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	s := pgusage.Budgets{Pool: pool}
	now := time.Unix(1700000000, 0).UTC()

	userSlot := func(eu string) int {
		t.Helper()
		var slot int
		if err := pool.QueryRow(ctx, `SELECT yanshi_user_slot($1)`, eu).Scan(&slot); err != nil {
			t.Fatal(err)
		}
		return slot
	}

	fencedUser := "fenced-user"
	fencedSlot := userSlot(fencedUser)
	var activeUser string
	for i := range 256 {
		cand := fmt.Sprintf("active-user-%d", i)
		if userSlot(cand) != fencedSlot {
			activeUser = cand
			break
		}
	}
	if activeUser == "" {
		t.Fatal("failed to find active user on a different slot")
	}

	for _, tc := range []struct {
		user string
		root string
		sid  string
		at   time.Time
	}{
		{user: fencedUser, root: "root-fenced", sid: "ses-fenced", at: now.Add(-time.Minute)},
		{user: activeUser, root: "root-active", sid: "ses-active", at: now},
	} {
		if err := s.InitBudget(ctx, "biz", tc.user, tc.root, tc.sid, map[string]int64{"tokens": 100}, tc.at); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Reserve(ctx, usage.BudgetReserveRequest{
			BudgetReservationKey: usage.BudgetReservationKey{
				BudgetKey: usage.BudgetKey{BusinessLine: "biz", EndUser: tc.user, RootExecID: tc.root},
				EffectID:  "eff-1",
				Dimension: "tokens",
			},
			SessionID: tc.sid,
			Amount:    10,
			At:        tc.at,
		}); err != nil {
			t.Fatal(err)
		}
	}

	if err := pg.SetSlotFences(ctx, pool, []int{fencedSlot}, shard.SlotFenced, 1); err != nil {
		t.Fatal(err)
	}
	rows, err := s.ClaimBudgetChecks(ctx, now.Add(time.Hour), 10)
	if err != nil {
		t.Fatalf("ClaimBudgetChecks should skip fenced slot without YS001, got %v", err)
	}
	if len(rows) != 1 || rows[0].EndUser != activeUser {
		t.Fatalf("expected only active user reservation claimed, got %+v", rows)
	}
}
