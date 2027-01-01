package wiring_test

import (
	"fmt"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshottest"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestSnapshotDeletionBarrier(t *testing.T) {
	stores := wiring.Memory(clock.Real{})
	s := stores.Snapshots
	snapshottest.RunDeletionBarrier(t, s, stores.Deletions, func(t *testing.T, id string) {
		t.Helper()
		if got, err := s.Get(t.Context(), id); err != nil || got != nil {
			t.Errorf("snapshot still present after Complete: got=%v err=%v", got, err)
		}
	})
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
				p := &v1.Proposal{
					ProposalId: fmt.Sprintf("p%d", i), ExecId: "exec", ExecEpoch: 1,
					ExpectedStateRev: uint64(i), ConsumedSeq: st.Seq, Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
					NewExactSnapshot: []byte("fixture"), Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
				}
				nextSt, _, _, err := k.Service.SubmitProposalWithState(ctx, st, p, nil)
				if err != nil {
					t.Fatal(err)
				}
				st = nextSt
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
