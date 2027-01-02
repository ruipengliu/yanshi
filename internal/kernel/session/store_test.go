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

type noOwnerLiveLog struct {
	eventlog.Log
	inner eventlog.ProjectionLoader
}

func (l noOwnerLiveLog) LoadProjection(ctx context.Context, sid string, include, _ bool) (eventlog.Projection, error) {
	// 模拟 sessions 行缺失时 LoadProjection 未能提前判定用户墓碑且 Live.EndUser 为空。
	p, err := l.inner.LoadProjection(ctx, sid, include, false)
	if err != nil {
		return p, err
	}
	p.Visibility = eventlog.Visibility{Live: lifecycle.SessionOnly(sid)}
	return p, nil
}

func (l noOwnerLiveLog) SyncProjection(ctx context.Context, scope lifecycle.Scope, afterSeq uint64) (eventlog.ProjectionDelta, error) {
	return l.inner.SyncProjection(ctx, scope, afterSeq)
}

type noOwnerLiveView struct {
	storage.SessionView
}

func (v noOwnerLiveView) LoadProjection(ctx context.Context, include, _ bool) (storage.LogProjection, error) {
	p, err := v.SessionView.LoadProjection(ctx, include, false)
	if err != nil {
		return p, err
	}
	p.Visibility = storage.Visibility{Live: storage.Scope{SessionID: v.Scope().SessionID}}
	return p, nil
}

func TestStoreEndUserTombstoneWithoutLiveEndUser(t *testing.T) {
	ctx := t.Context()
	cores := memstore.New(memstore.Options{}).CoreStores()
	const sid = "ses_eu_gone"
	createdEv := created()
	bl, eu := createdEv.GetSessionCreated().GetBusinessLine(), createdEv.GetSessionCreated().GetEndUser()
	if err := testAppend(ctx, cores.SessionTx, sid, 0, build(createdEv)...); err != nil {
		t.Fatal(err)
	}
	baseStore := &Store{Log: cores.Log, SessionTx: cores.SessionTx, Deletions: cores.Deletions}
	baseStore.BindIntegrated(cores.Snapshots, cores.Deletions)
	known, err := baseStore.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cores.Deletions.MarkEndUser(ctx, &storage.EndUserTombstone{
		BusinessLine: bl, EndUser: eu, RequestID: "req-eu",
	}); err != nil {
		t.Fatal(err)
	}

	wrappedLog := noOwnerLiveLog{Log: cores.Log, inner: cores.Log.(eventlog.ProjectionLoader)}
	store := &Store{Log: wrappedLog, SessionTx: cores.SessionTx, Deletions: cores.Deletions}
	store.BindIntegrated(cores.Snapshots, cores.Deletions)

	if _, _, err := store.LoadReadOnly(ctx, sid); !errors.Is(err, ErrGone) {
		t.Fatalf("LoadReadOnly = %v, want ErrGone", err)
	}
	if _, _, err := store.LoadOrSyncReadOnly(ctx, lifecycle.SessionOnly(sid), nil); !errors.Is(err, ErrGone) {
		t.Fatalf("LoadOrSyncReadOnly(fallback) = %v, want ErrGone", err)
	}
	if _, _, err := store.LoadOrSyncReadOnly(ctx, lifecycle.SessionOnly(sid), known); !errors.Is(err, ErrGone) {
		t.Fatalf("LoadOrSyncReadOnly(sync) = %v, want ErrGone", err)
	}
	if _, err := cores.SessionTx.Transact(ctx, storage.Scope{SessionID: sid}, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
		wrappedView := noOwnerLiveView{SessionView: view}
		if _, _, err := store.LoadOrSyncInTx(txCtx, lifecycle.SessionOnly(sid), wrappedView, nil); !errors.Is(err, ErrGone) {
			t.Errorf("LoadOrSyncInTx(full) = %v, want ErrGone", err)
		}
		if _, _, err := store.LoadOrSyncInTx(txCtx, lifecycle.SessionOnly(sid), wrappedView, known); !errors.Is(err, ErrGone) {
			t.Errorf("LoadOrSyncInTx(sync) = %v, want ErrGone", err)
		}
		return storage.SessionCommit{}, nil
	}); err != nil && !errors.Is(err, storage.ErrGone) {
		t.Fatalf("Transact = %v", err)
	}
}
