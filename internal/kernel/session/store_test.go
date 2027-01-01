package session

import (
	"context"
	"errors"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

// stampingLog 在判定冲突之前就给事件编号（早先 pglog 的行为）。
type stampingLog struct{ eventlog.Log }

func (l stampingLog) Append(ctx context.Context, scope lifecycle.Scope, expected uint64, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	for i, e := range events {
		e.Seq = expected + uint64(i) + 1
	}
	return l.Log.Append(ctx, scope, expected, envelopes, events...)
}

// 冲突后同步、以同一批事件重试必须成功：Worker 与 Hub 的冲突重试都复用原来的事件。
func TestCommitRetriesSameEventsAfterConflict(t *testing.T) {
	ctx := context.Background()
	for name, log := range map[string]eventlog.Log{"memlog": memstore.New(memstore.Options{}).CoreStores().Log, "stamping": stampingLog{memstore.New(memstore.Options{}).CoreStores().Log}} {
		t.Run(name, func(t *testing.T) {
			store := &Store{Log: log, IDs: ids.Sequential("e"), Clock: clock.Real{}}
			if _, err := log.Append(ctx, lifecycle.SessionOnly("s"), 0, nil, build(created(), requested("r1"), attempt("r1", 1))...); err != nil {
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
	store := &Store{Log: memstore.New(memstore.Options{}).CoreStores().Log, IDs: gen, Clock: clock.Real{}}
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

type integratedCache struct{ Snapshots }

func (integratedCache) IntegratedWithLog(eventlog.Log) bool { return true }

func TestIntegratedSnapshotBoundToSession(t *testing.T) {
	ctx := t.Context()
	log := memstore.New(memstore.Options{}).CoreStores().Log
	for _, sid := range []string{"target", "other"} {
		if _, err := log.Append(ctx, lifecycle.SessionOnly(sid), 0, nil, build(created(), requested(sid))...); err != nil {
			t.Fatal(err)
		}
	}
	store := &Store{Log: log}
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
			reader := &Store{Log: wrongSnapshotLog{log, snap}, Snapshots: integratedCache{}}
			got, base, err := reader.LoadReadOnly(ctx, "target")
			if err != nil || base != 0 || got.SessionID != "target" || got.Executions.Get("target") == nil || got.Executions.Get("other") != nil {
				t.Errorf("accepted bad projection: base=%d err=%v", base, err)
			}
		})
	}
}
