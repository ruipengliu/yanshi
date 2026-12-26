package session

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
)

// 只破坏增量查询返回的锚点，完整日志仍可正常重放。
type badAnchorLog struct {
	eventlog.Log
	wrongSession bool
}

func (l badAnchorLog) Read(ctx context.Context, id string, after uint64, limit int) ([]*v2.Event, error) {
	events, err := l.Log.Read(ctx, id, after, limit)
	if after > 0 && len(events) > 0 {
		events[0] = proto.CloneOf(events[0])
		if l.wrongSession {
			events[0].SessionId = "other"
		} else {
			events[0].Seq++
		}
	}
	return events, err
}

func TestLoadReadOnlySnapshotValidation(t *testing.T) {
	for _, name := range []string{"Valid", "Corrupt", "UnknownEffect", "WrongSession", "OldVersion", "WrongAnchorSeq", "WrongAnchorSession", "Deleted"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			store, want := updateFixture(t, memlog.New())
			snap := want.Snapshot()
			if err := store.Commit(ctx, want, steered("r1")); err != nil {
				t.Fatal(err)
			}
			var wantBase uint64
			switch name {
			case "Valid":
				wantBase = snap.Seq
			case "UnknownEffect":
				snap.Executions[0].EffectIds = []string{"missing"}
			case "WrongSession":
				snap.SessionId = "other"
			case "OldVersion":
				snap.Version--
			case "WrongAnchorSeq", "WrongAnchorSession":
				store.Log = badAnchorLog{store.Log, name == "WrongAnchorSession"}
			case "Deleted":
				if err := store.Log.Delete(ctx, "s"); err != nil {
					t.Fatal(err)
				}
				want = &State{SessionID: "s"}
			}
			data, err := proto.Marshal(snap)
			if err != nil {
				t.Fatal(err)
			}
			if name == "Corrupt" {
				data = []byte{0xff}
			}
			snaps := NewMemSnapshots()
			snaps.m["s"] = data
			store.Snapshots, store.SnapshotEvery = snaps, 1
			got, base, err := store.LoadReadOnly(ctx, "s")
			if err != nil || base != wantBase || !Equal(got, want) {
				t.Fatalf("LoadReadOnly = %v, base=%d (want %d), err=%v", got, base, wantBase, err)
			}
			if name == "Valid" {
				if cached, err := snaps.Get(ctx, "s"); err != nil || cached.GetSeq() != wantBase {
					t.Fatalf("read-only load changed snapshot: seq=%d, err=%v", cached.GetSeq(), err)
				}
				if _, err := store.Load(ctx, "s"); err != nil {
					t.Fatal(err)
				}
				if cached, err := snaps.Get(ctx, "s"); err != nil || cached.GetSeq() != want.Seq {
					t.Fatalf("ordinary load did not advance snapshot: seq=%d, err=%v", cached.GetSeq(), err)
				}
			}
		})
	}
}
