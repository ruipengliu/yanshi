package wiring_test

import (
	"context"
	"fmt"
	"testing"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshottest"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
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
		err := k.Service.ExecutionTransaction(ctx, lifecycle.Scope{SessionID: sid}, func(tx context.Context, exec service.ExecutionStores) error {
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

// 同一 Worker 持续持有投影时，即使没有普通的 Load，冷启动仍只需重放一个快照周期以内的尾部。
func TestKnownProjectionAdvancesSnapshots(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			stores := wiring.Memory(clock.Real{})
			if backend == "postgres" {
				pool, n := pgtest.Fresh(t)
				stores = pgwiring.Postgres(pool, n, clock.Real{})
			}
			k, st := activeProjection(t, stores)
			const every = 8
			k.Store.SnapshotEvery = every
			start := st.Seq
			if err := k.Store.Snapshots.Put(ctx, st.Snapshot()); err != nil {
				t.Fatal(err)
			}
			for i := range 3*every + 3 {
				p := &v2.Proposal{
					ProposalId: fmt.Sprintf("p%d", i), ExecId: "exec", ExecEpoch: 1,
					ExpectedStateRev: uint64(i), ConsumedSeq: st.Seq, Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
					NewExactSnapshot: []byte("fixture"), Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
				}
				if _, _, err := k.Service.SubmitProposalWithState(ctx, st, p, nil); err != nil {
					t.Fatal(err)
				}
				if st.Seq != start+uint64(i+1) {
					t.Fatalf("unexpected seq=%d after commit %d", st.Seq, i+1)
				}
				if (i+1)%every == 0 {
					snap, err := stores.Snapshots.Get(ctx, st.SessionID)
					if err != nil || snap.GetSeq() != st.Seq {
						t.Fatalf("persisted snapshot at %d, want %d, err=%v", snap.GetSeq(), st.Seq, err)
					}
				}
			}
			fresh := wiring.New(stores, wiring.Options{})
			cold, base, err := fresh.Store.LoadReadOnly(ctx, st.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			if cold.Seq-base != 3 || !proto.Equal(cold.Snapshot(), st.Snapshot()) {
				t.Fatalf("cold projection differs or replayed wrong tail, seq=%d base=%d", cold.Seq, base)
			}
		})
	}
}
