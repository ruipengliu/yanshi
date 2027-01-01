package session

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

// 只破坏增量查询返回的锚点，完整日志仍可正常重放。
type badAnchorLog struct {
	eventlog.Log
	wrongSession bool
}

func (l badAnchorLog) Read(ctx context.Context, id string, after uint64, limit int) ([]*v1.Event, error) {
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
	for _, name := range []string{"Valid", "Corrupt", "UnknownEffect", "OversizedInputWindow", "WrongSession", "OldVersion", "WrongAnchorSeq", "WrongAnchorSession", "Deleted"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			store, want := updateFixture(t, memstore.New(memstore.Options{}).CoreStores().Log)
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
			case "OversizedInputWindow":
				snap.Inputs = make([]*v1.InputSnapshot, MaxRecentInputs+1)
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
			data, err := snapshotcodec.Encode(snap)
			if err != nil {
				t.Fatal(err)
			}
			if name == "Corrupt" {
				data = []byte{0xff}
			}
			snaps := newTestSnapshots()
			snaps.corrupt["s"] = snapshotRow{seq: snap.GetSeq(), data: data}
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

func TestMemSnapshotRejectsPlausibleCorruption(t *testing.T) {
	snaps := newTestSnapshots()
	_, st := updateFixture(t, memstore.New(memstore.Options{}).CoreStores().Log)
	base := st.Snapshot()
	base.Created.BusinessLine = "source-owner"
	if err := snaps.Put(t.Context(), base); err != nil {
		t.Fatal(err)
	}
	data, err := snapshotcodec.Encode(base)
	if err != nil {
		t.Fatal(err)
	}
	offset := bytes.Index(data, []byte("source-owner"))
	if offset < 0 {
		t.Fatal("expected short, uncompressed fixture")
	}
	data[offset] ^= 1
	snaps.corrupt[base.SessionId] = snapshotRow{seq: base.Seq, data: data}
	if got, err := snaps.Get(t.Context(), base.SessionId); got != nil || !errors.Is(err, ErrSnapshotCorrupt) {
		t.Error("valid protobuf with altered ownership escaped detection")
	}
}

func TestDualVersionSnapshotRangeAndRepair(t *testing.T) {
	_, st := updateFixture(t, memstore.New(memstore.Options{}).CoreStores().Log)
	snap := st.Snapshot()
	prev := proto.CloneOf(snap)
	prev.Version = ProjectionVersion - 1

	// 当允许 N-1/N 窗口时，N-1 快照可无损恢复，N-2 与 N+1 仍拒绝。
	if got, err := fromSnapshotInRange(prev, ProjectionVersion-1, ProjectionVersion); err != nil || !Equal(got, st) {
		t.Fatalf("fromSnapshotInRange(N-1) = %v, err=%v", got, err)
	}
	tooOld := proto.CloneOf(snap)
	tooOld.Version = ProjectionVersion - 2
	if _, err := fromSnapshotInRange(tooOld, ProjectionVersion-1, ProjectionVersion); err == nil {
		t.Fatal("accepted N-2 snapshot outside compatible window")
	}
	future := proto.CloneOf(snap)
	future.Version = ProjectionVersion + 1
	if _, err := fromSnapshotInRange(future, ProjectionVersion-1, ProjectionVersion); err == nil {
		t.Fatal("accepted N+1 snapshot outside compatible window")
	}

	// CanRepairSnapshot 允许 N 原地升级 N-1，但禁止旧进程覆盖 N+1。
	prevBytes, err := snapshotcodec.Encode(prev)
	if err != nil {
		t.Fatal(err)
	}
	if !CanRepairSnapshot(prevBytes, snap) {
		t.Fatal("CanRepairSnapshot rejected N-1 -> N upgrade")
	}
	futureBytes, err := snapshotcodec.Encode(future)
	if err != nil {
		t.Fatal(err)
	}
	if CanRepairSnapshot(futureBytes, snap) {
		t.Fatal("CanRepairSnapshot allowed N+1 -> N downgrade")
	}
}
