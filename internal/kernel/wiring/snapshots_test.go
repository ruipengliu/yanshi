package wiring_test

import (
	"context"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshottest"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestShardedExecutionSnapshotReadOnly(t *testing.T) {
	ctx := t.Context()
	locator := splitLocator(t)
	parts := map[int]wiring.Stores{}
	for id := range 2 {
		parts[id] = wiring.MemoryShard(clock.Real{}, locator)
	}
	stores, err := wiring.Sharded(ctx, locator, parts, wiring.ShardOptions{DeterministicQueues: true})
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(stores, wiring.Options{})
	k.Store.SnapshotEvery = 1
	for id := range 2 {
		sid := keysIn(t, locator, id, "u")
		st := &session.State{SessionID: sid}
		if err := k.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
			BusinessLine: "bl", EndUser: "u", Target: &v2.TargetRef{TargetId: "t"},
		}}}); err != nil {
			t.Fatal(err)
		}
		err := k.Service.ExecutionTransaction(ctx, sid, func(tx context.Context, exec service.ExecutionStores) error {
			if exec.Store.Snapshots != parts[id].Snapshots || exec.Store.Outbox != nil || exec.Store.Interactions != nil {
				t.Fatal("incorrect execution stores")
			}
			_, err := exec.Store.Load(tx, sid)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if snap, err := stores.Snapshots.Get(ctx, sid); err != nil || snap != nil {
			t.Fatalf("transactional Load wrote snapshot = %v, %v", snap, err)
		}
		if _, err := k.Store.Load(ctx, sid); err != nil {
			t.Fatal(err)
		}
		if snap, err := parts[id].Snapshots.Get(ctx, sid); err != nil || snap.GetSeq() != 1 {
			t.Fatalf("snapshot on shard %d = %v, %v", id, snap, err)
		}
	}
}

func TestSnapshotDeletionBarrier(t *testing.T) {
	for name, stores := range map[string]wiring.Stores{
		"Memory":      wiring.Memory(clock.Real{}),
		"MemoryShard": wiring.MemoryShard(clock.Real{}, shard.DefaultLocator()),
	} {
		t.Run(name, func(t *testing.T) {
			s := stores.Snapshots.(*session.MemSnapshots)
			snapshottest.RunDeletionBarrier(t, s, stores.Deletions, func(t *testing.T, id string) {
				t.Helper()
				if s.Has(id) {
					t.Error("snapshot still present after Complete")
				}
			})
		})
	}
}
