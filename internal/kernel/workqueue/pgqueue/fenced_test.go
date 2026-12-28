package pgqueue_test

import (
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestFencedSlotsExcludedFromDepthsAndCapacity(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	clk := clock.NewFake(time.Unix(1700000000, 0))
	q := pgqueue.New(pool, clk, pgqueue.Sessions)

	gen := ids.Sequential("fq")
	fencedSID, err := gen.Session("u1")
	if err != nil {
		t.Fatal(err)
	}
	fencedSlot, err := shard.SessionSlotOf(fencedSID)
	if err != nil {
		t.Fatal(err)
	}
	var activeSID string
	for i := 0; i < 64; i++ {
		cand, err := gen.Session("u2")
		if err != nil {
			t.Fatal(err)
		}
		slot, err := shard.SessionSlotOf(cand)
		if err != nil {
			t.Fatal(err)
		}
		if slot != fencedSlot {
			activeSID = cand
			break
		}
	}
	if activeSID == "" {
		t.Fatal("failed to allocate active session on a different slot")
	}

	class := workqueue.Class{BusinessLine: "biz", Priority: workqueue.Interactive}
	if err := q.Enqueue(ctx, fencedSID, class); err != nil {
		t.Fatal(err)
	}
	// 容量为 1 时，围栏前活跃会话入队应触发 ErrFull。
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return q.CheckCapacity(ctx, tx, activeSID, workqueue.Wake{Class: class, MaxReady: 1})
	})
	if !errors.Is(err, workqueue.ErrFull) {
		t.Fatalf("expected ErrFull before fencing, got %v", err)
	}

	// 将源槽位标记为 fenced 但不清理历史行。
	if err := pg.SetSlotFences(ctx, pool, []int{fencedSlot}, shard.SlotFenced, 1); err != nil {
		t.Fatal(err)
	}
	depths, err := q.Depths(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(depths) != 0 {
		t.Fatalf("expected fenced slot excluded from Depths, got %+v", depths)
	}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return q.CheckCapacity(ctx, tx, activeSID, workqueue.Wake{Class: class, MaxReady: 1})
	})
	if err != nil {
		t.Fatalf("expected fenced slot excluded from CheckCapacity, got %v", err)
	}
	if err := q.Enqueue(ctx, activeSID, class); err != nil {
		t.Fatal(err)
	}
	depths, err = q.Depths(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(depths) != 1 || depths[0].Ready != 1 {
		t.Fatalf("expected only active slot in Depths, got %+v", depths)
	}
}
