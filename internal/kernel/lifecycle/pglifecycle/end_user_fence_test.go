package pglifecycle_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestPruneEndUsersSkipsFencedSlot(t *testing.T) {
	ctx := t.Context()
	pool, notifier := pgtest.Fresh(t)
	d := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
	now := time.Unix(1700000000, 0).UTC()

	userSlot := func(eu string) int {
		t.Helper()
		var slot int
		if err := pool.QueryRow(ctx, `SELECT yanshi_user_slot($1)`, eu).Scan(&slot); err != nil {
			t.Fatal(err)
		}
		return slot
	}

	fencedUser := "fenced-eu"
	fencedSlot := userSlot(fencedUser)
	var activeUser string
	for i := range 256 {
		cand := fmt.Sprintf("active-eu-%d", i)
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
		req  string
		at   time.Time
	}{
		{user: fencedUser, req: "req-fenced", at: now.Add(-2 * time.Minute)},
		{user: activeUser, req: "req-active", at: now.Add(-time.Minute)},
	} {
		b, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
			BusinessLine: "biz",
			EndUser:      tc.user,
			RequestID:    tc.req,
			RequestedAt:  tc.at,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := d.SealEndUser(ctx, b); err != nil {
			t.Fatal(err)
		}
		if err := d.CompleteEndUser(ctx, b, tc.at, tc.at.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
	}

	if err := pg.SetSlotFences(ctx, pool, []int{fencedSlot}, shard.SlotFenced, 1); err != nil {
		t.Fatal(err)
	}
	var pruned []string
	err := d.PruneEndUsers(ctx, now.Add(time.Hour), 10, func(_ context.Context, _, eu string) error {
		pruned = append(pruned, eu)
		return nil
	})
	if err != nil {
		t.Fatalf("PruneEndUsers should skip fenced slot without YS001, got %v", err)
	}
	if len(pruned) != 1 || pruned[0] != activeUser {
		t.Fatalf("expected only active user pruned, got %v", pruned)
	}
}
