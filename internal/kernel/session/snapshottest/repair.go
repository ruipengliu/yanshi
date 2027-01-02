package snapshottest

import (
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// RunHeadRepair 验证静止会话在升级后只需一次全量重放。没有新事件可用于推进快照序号。
func RunHeadRepair(t *testing.T, log eventlog.Log, tx storage.SessionTx, snaps session.Snapshots, corrupt func(*testing.T, string)) {
	t.Helper()
	ctx := t.Context()
	store := session.Store{Log: log, SessionTx: tx, Clock: clock.Real{}, IDs: ids.Sequential("e"), Snapshots: snaps, SnapshotEvery: 1}
	for _, name := range []string{"Old", "Invalid", "Corrupt"} {
		t.Run(name, func(t *testing.T) {
			sid, err := ids.SessionID(name, "u")
			if err != nil {
				t.Fatal(err)
			}
			st := &session.State{SessionID: sid}
			created := &v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "echo"}}
			if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: created}}); err != nil {
				t.Fatal(err)
			}
			bad := st.Snapshot()
			switch name {
			case "Old":
				bad.Version--
			case "Invalid":
				bad.DispatchedEffects = []string{"unknown"}
			}
			if err := snaps.Put(ctx, bad); err != nil {
				t.Fatal(err)
			}
			if name == "Corrupt" {
				corrupt(t, sid)
			}
			verify := func(base uint64) {
				t.Helper()
				got, seq, err := store.LoadReadOnly(ctx, sid)
				if err != nil || seq != base || !proto.Equal(got.Snapshot(), st.Snapshot()) {
					t.Fatalf("read-only: base=%d want %d, err=%v", seq, base, err)
				}
			}
			verify(0)
			if got, err := store.LoadLive(ctx, sid, nil); err != nil || !proto.Equal(got.Snapshot(), st.Snapshot()) {
				t.Fatalf("live replay mismatch: %v", err)
			}
			verify(st.Seq)
		})
	}
}

func checkSameSeq(t *testing.T, s session.Snapshots) {
	t.Helper()
	ctx := t.Context()
	for _, name := range []string{"Valid", "Future", "InvalidRepair"} {
		t.Run(name, func(t *testing.T) {
			id := "ses_v1_000_000_" + name
			snap := &v1.SessionSnapshot{SessionId: id, Seq: 6, Version: session.ProjectionVersion, Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}}
			next := proto.CloneOf(snap)
			next.Closed = &v1.SessionClosed{}
			switch name {
			case "Future":
				snap.Version++
			case "InvalidRepair":
				snap.Version--
				next.DispatchedEffects = []string{"unknown"}
			}
			for _, v := range []*v1.SessionSnapshot{snap, next} {
				if err := s.Put(ctx, v); err != nil {
					t.Fatal(err)
				}
			}
			if got, err := s.Get(ctx, id); err != nil || !proto.Equal(got, snap) {
				t.Fatalf("same-sequence snapshot overwritten: %v", err)
			}
		})
	}
}
