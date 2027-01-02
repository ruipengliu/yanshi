package session

import (
	"context"
	"errors"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func testAppend(ctx context.Context, tx storage.SessionTx, sid string, expected uint64, events ...*v1.Event) error {
	_, err := tx.Transact(ctx, lifecycle.SessionOnly(sid), func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{ExpectedSeq: expected, Events: events}, nil
	})
	return err
}

// stampingTx 在判定冲突之前就给事件编号（早先 pglog 的行为）。
type stampingTx struct{ storage.SessionTx }

func (t stampingTx) Transact(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	return t.SessionTx.Transact(ctx, scope, func(ctx context.Context, v storage.SessionView) (storage.SessionCommit, error) {
		commit, err := fn(ctx, v)
		if err != nil {
			return commit, err
		}
		for i, e := range commit.Events {
			e.Seq = commit.ExpectedSeq + uint64(i) + 1
		}
		return commit, nil
	})
}

// 冲突后同步、以同一批事件重试必须成功：Worker 与 Hub 的冲突重试都复用原来的事件。
func TestCommitRetriesSameEventsAfterConflict(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		stamping bool
	}{
		{name: "memstore"},
		{name: "stamping", stamping: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cores := memstore.New(memstore.Options{}).CoreStores()
			tx := cores.SessionTx
			if tc.stamping {
				tx = stampingTx{tx}
			}
			store := &Store{Log: cores.Log, SessionTx: tx, IDs: ids.Sequential("e"), Clock: clock.Real{}}
			if err := testAppend(ctx, tx, "s", 0, build(created(), requested("r1"), attempt("r1", 1))...); err != nil {
				t.Fatal(err)
			}
			mine, err := store.Load(ctx, "s")
			if err != nil {
				t.Fatal(err)
			}
			other, _ := store.Load(ctx, "s")
			if err := store.Commit(ctx, other, steered("r1")); err != nil {
				t.Fatal(err)
			}
			msg := steered("r1")
			if err := store.Commit(ctx, mine, msg); !errors.Is(err, eventlog.ErrConflict) {
				t.Fatalf("err = %v, want conflict", err)
			}
			if err := store.SyncAfterConflict(ctx, mine); err != nil {
				t.Fatal(err)
			}
			if err := store.Commit(ctx, mine, msg); err != nil {
				t.Fatalf("retry after conflict: %v", err)
			}
			if mine.Seq != 5 {
				t.Fatalf("seq = %d, want 5", mine.Seq)
			}
		})
	}
}

func TestUpdatePreservesOnlyTheExplicitSessionEventID(t *testing.T) {
	ctx := t.Context()
	const sid = "ses_v1_000_000_current"
	gen := ids.Sequential("e")
	cores := memstore.New(memstore.Options{}).CoreStores()
	store := &Store{Log: cores.Log, SessionTx: cores.SessionTx, IDs: gen, Clock: clock.Real{}}
	st := &State{SessionID: sid}
	e := created()
	update := func() error {
		return store.Update(ctx, st, func(*State) (Decision, error) {
			return Decision{Events: []*v1.Event{e}, PreserveEventID: e}, nil
		})
	}
	for _, invalid := range []string{"", sid, "bad_prefix"} {
		e.Id = invalid
		if err := update(); !errors.Is(err, ErrInvalid) || st.Seq != 0 {
			t.Fatalf("预分配 ID %q 的提交错误 = %v，序号 = %d", e.Id, err, st.Seq)
		}
	}
	id, err := gen.ForSession("evt", sid)
	if err != nil {
		t.Fatal(err)
	}
	e.Id = id
	if err := update(); err != nil || e.GetId() != id {
		t.Fatalf("预分配 ID = %q，预期 %q，提交错误 = %v", e.GetId(), id, err)
	}
}

type wrongSnapshotLog struct {
	eventlog.Log
	snap *v1.SessionSnapshot
}

func (l wrongSnapshotLog) LoadProjection(ctx context.Context, sid string, include, _ bool) (eventlog.Projection, error) {
	if include {
		return eventlog.Projection{Snapshot: l.snap}, nil
	}
	rows, err := l.Read(ctx, sid, 0, 0)
	return eventlog.Projection{Events: rows}, err
}

func (wrongSnapshotLog) SyncProjection(context.Context, lifecycle.Scope, uint64) (eventlog.ProjectionDelta, error) {
	return eventlog.ProjectionDelta{}, errors.New("unexpected delta")
}

func TestIntegratedSnapshotBoundToSession(t *testing.T) {
	ctx := t.Context()
	cores := memstore.New(memstore.Options{}).CoreStores()
	for _, sid := range []string{"target", "other"} {
		if err := testAppend(ctx, cores.SessionTx, sid, 0, build(created(), requested(sid))...); err != nil {
			t.Fatal(err)
		}
	}
	store := &Store{Log: cores.Log, SessionTx: cores.SessionTx}
	other, err := store.Load(ctx, "other")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"foreign", "missing_created", "zero_seq"} {
		t.Run(mode, func(t *testing.T) {
			snap := other.Snapshot()
			if mode != "foreign" {
				snap.SessionId = "target"
			}
			switch mode {
			case "missing_created":
				snap.Created = nil
			case "zero_seq":
				snap.Seq = 0
			}
			snaps := cores.Snapshots
			reader := &Store{Log: wrongSnapshotLog{cores.Log, snap}, Snapshots: snaps}
			reader.BindIntegrated(snaps, nil)
			got, base, err := reader.LoadReadOnly(ctx, "target")
			if err != nil || base != 0 || got.SessionID != "target" || got.Executions.Get("target") == nil || got.Executions.Get("other") != nil {
				t.Errorf("accepted bad projection: base=%d err=%v", base, err)
			}
		})
	}
}
