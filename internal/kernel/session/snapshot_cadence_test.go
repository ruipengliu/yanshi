package session

import (
	"fmt"
	"slices"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// 同一批启动的会话不应在同一轮全部重写快照。更换进程不改变各自的首次写入位置，
// 后续写入仍以真实持久化的序号为基准，不能因错峰反复提前。
func TestSnapshotCadence(t *testing.T) {
	ctx := t.Context()
	var buckets [10]int
	first := func(sid string, every int) uint64 {
		t.Helper()
		snaps := newTestSnapshots()
		store := Store{Snapshots: snaps, SnapshotEvery: every}
		st := &State{SessionID: sid, Created: &v1.SessionCreated{}}
		for st.Seq = 1; st.Seq <= 200; st.Seq++ {
			if err := store.SnapshotIfDue(ctx, st, 0); err != nil {
				t.Fatal(err)
			}
			if snaps.Has(sid) {
				return st.Seq
			}
		}
		t.Fatal("snapshot overdue")
		return 0
	}
	for i := range 512 {
		sid := fmt.Sprintf("batch_%04d", i)
		seq := first(sid, 0)
		if seq < 20 || seq != first(sid, 0) {
			t.Fatal("first snapshot too early or changed across restarts")
		}
		buckets[(seq-1)/20]++
		if first(sid, 8) != 8 {
			t.Fatal("explicit snapshot interval ignored")
		}
		snaps := newTestSnapshots()
		store := Store{Snapshots: snaps}
		st := &State{SessionID: sid, Created: &v1.SessionCreated{}, Seq: seq + 199}
		if err := store.SnapshotIfDue(ctx, st, seq); err != nil || snaps.Has(sid) {
			t.Fatalf("premature snapshot: %v", err)
		}
		st.Seq++
		if err := store.SnapshotIfDue(ctx, st, seq); err != nil || !snaps.Has(sid) {
			t.Fatalf("missing snapshot: %v", err)
		}
	}
	if slices.Max(buckets[:]) > 128 {
		t.Fatalf("snapshot write burst: %v", buckets)
	}
}
