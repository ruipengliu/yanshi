package pglifecycle_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestIndexAndDeletionsReturnSlotFenced(t *testing.T) {
	ctx := t.Context()
	pool, notifier := pgtest.Fresh(t)
	idx := pglifecycle.Index{Pool: pool}
	del := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
	const eu, sid = "eu-fence-read", "ses_v1_000_000_fenceread"
	now := time.Unix(1700000000, 0).UTC()
	if _, err := idx.Put(ctx, &lifecycle.Session{
		ID: sid, BusinessLine: "bl", EndUser: eu, TargetID: "t", CreatedAt: now, LastInputAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pg.SetSlotFences(ctx, pool, []int{shard.Hash(eu)}, shard.SlotFenced, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Get(ctx, eu, sid); !errors.Is(err, shard.ErrSlotFenced) {
		t.Fatalf("Index.Get err = %v, want ErrSlotFenced", err)
	}
	if _, _, err := idx.List(ctx, "bl", eu, "", 10); !errors.Is(err, shard.ErrSlotFenced) {
		t.Fatalf("Index.List err = %v, want ErrSlotFenced", err)
	}
	if rows, _, err := idx.List(ctx, "bl", "", "", 10); err != nil || len(rows) != 0 {
		t.Fatalf("Index.List fanout = (%d, %v), want (0, nil)", len(rows), err)
	}
	if err := pg.SetSlotFences(ctx, pool, []int{pg.SessionSlotArg(sid)}, shard.SlotFenced, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.LookupSession(ctx, sid); !errors.Is(err, shard.ErrSlotFenced) {
		t.Fatalf("Index.LookupSession err = %v, want ErrSlotFenced", err)
	}
	if _, err := del.Get(ctx, sid); !errors.Is(err, shard.ErrSlotFenced) {
		t.Fatalf("Deletions.Get err = %v, want ErrSlotFenced", err)
	}
}
