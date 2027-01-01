package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type offlineOwner struct {
	lifecycle.Deletions
	err error
}

func (d offlineOwner) GetEndUser(context.Context, string, string) (*lifecycle.EndUserTombstone, error) {
	return nil, d.err
}

func (d offlineOwner) Blocked(context.Context, lifecycle.Scope) (bool, error) {
	return false, d.err
}

// 领取任务不代表允许接管。归属不可查时保留任务，已注销时确认清理。
func TestWorkerChecksVisibilityBeforeTakeover(t *testing.T) {
	for _, mode := range []string{"session", "owner", "unavailable", "live"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			f := newDrainSetup(t, 0)
			snaps := memstore.New(memstore.Options{}).CoreStores().Snapshots
			f.store.Snapshots, f.store.SnapshotEvery = snaps, 1
			d := memstore.New(memstore.Options{}).CoreStores().Deletions
			f.store.Deletions = d
			unavailable := errors.New("owner storage offline")
			switch mode {
			case "session":
				if _, err := d.Mark(ctx, &lifecycle.Tombstone{SessionID: f.sid, BusinessLine: "bl", RequestID: "erase"}); err != nil {
					t.Fatal(err)
				}
			case "owner":
				if _, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "erase"}); err != nil {
					t.Fatal(err)
				}
			case "unavailable":
				f.store.Deletions = offlineOwner{d, unavailable}
			}
			_, err := f.w.Step(ctx)
			switch mode {
			case "unavailable":
				if !errors.Is(err, unavailable) {
					t.Errorf("inaccessible owner, got %v", err)
				}
				if err := f.w.Stop(ctx); err != nil {
					t.Errorf("stop: %v", err)
				}
				f.assertReclaimable(t)
			case "live":
				if err != nil {
					t.Fatal(err)
				}
			default:
				if err != nil || f.q.Has(f.sid) {
					t.Errorf("deleted work still queued=%v err=%v", f.q.Has(f.sid), err)
				}
			}
			events, err := f.store.Log.Read(ctx, f.sid, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			hasSnap := func(id string) bool {
				got, err := snaps.Get(ctx, id)
				return err == nil && got != nil
			}
			if mode == "live" {
				if len(events) != 3 || events[2].GetExecutionStarted().GetExecEpoch() != 1 || !hasSnap(f.sid) {
					t.Errorf("live control events=%d snapshot=%v", len(events), hasSnap(f.sid))
				}
			} else if len(events) != 2 || hasSnap(f.sid) {
				t.Errorf("unexpected takeover, events=%d snapshot=%v", len(events), hasSnap(f.sid))
			}
			select {
			case <-f.loop.started:
				t.Fatal("unexpected decision")
			default:
			}
		})
	}
}

type beforeEpoch struct {
	fakeExecService
	change func()
}

func (b beforeEpoch) ExecutionRoot(ctx context.Context, st *session.State, id string) (string, *v1.ExecutionCallBudget, error) {
	b.change()
	return b.fakeExecService.ExecutionRoot(ctx, st, id)
}

func TestWorkerRechecksVisibilityOnEpochWrite(t *testing.T) {
	for _, mode := range []string{"owner", "unavailable", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			f := newDrainSetup(t, 0)
			d := memstore.New(memstore.Options{}).CoreStores().Deletions
			f.store.Deletions = d
			unavailable := errors.New("owner storage offline")
			erase := func() {
				if _, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "erase"}); err != nil {
					t.Fatal(err)
				}
			}
			wantEvents := 2
			if mode != "shutdown" {
				f.w.cfg.ExecutionService = beforeEpoch{change: func() {
					if mode == "unavailable" {
						f.store.Deletions = offlineOwner{d, unavailable}
						return
					}
					erase()
				}}
			}
			_, err := f.w.Step(ctx)
			switch mode {
			case "shutdown":
				if err != nil {
					t.Fatal(err)
				}
				erase()
				err = f.w.Stop(ctx)
				wantEvents = 3
			case "unavailable":
				if !errors.Is(err, unavailable) {
					t.Errorf("inaccessible owner, got %v", err)
				}
				err = f.w.Stop(ctx)
				f.assertReclaimable(t)
			}
			if err != nil {
				t.Errorf("worker: %v", err)
			}
			if mode != "unavailable" && f.q.Has(f.sid) {
				t.Error("deleted work remains queued")
			}
			events, err := f.store.Log.Read(ctx, f.sid, 0, 0)
			if err != nil || len(events) != wantEvents {
				t.Fatalf("events=%d want=%d err=%v", len(events), wantEvents, err)
			}
		})
	}
}

// 热投影仍可能在生成请求时得知注销。仅真实屏障可以丢弃队列项；依赖报告的
// ErrGone 也可能属于其它会话，不能据此吞掉当前会话的工作。
func TestWorkerReleasesOnlyConfirmedGoneWork(t *testing.T) {
	for _, phase := range []string{"deleted", "unconfirmed", "offline"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			f := newDrainSetup(t, 0)
			d := memstore.New(memstore.Options{}).CoreStores().Deletions
			f.store.Deletions = d
			unavailable := errors.New("owner offline")
			if _, err := f.w.Step(ctx); err != nil {
				t.Fatal(err)
			}
			f.w.cfg.ExecutionService = fakeExecService{build: func(ctx context.Context, _ *session.State, _ string) (*v1.DecideRequest, error) {
				switch phase {
				case "deleted":
					if _, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "erase"}); err != nil {
						return nil, err
					}
				case "offline":
					f.store.Deletions = offlineOwner{d, unavailable}
				}
				return nil, session.ErrGone
			}}
			_, err := f.w.Step(ctx)
			if phase == "offline" && !errors.Is(err, unavailable) || phase != "offline" && err != nil {
				t.Errorf("worker returned %v", err)
			}
			if phase == "deleted" {
				if f.q.Has(f.sid) {
					t.Error("deleted work left leased")
				}
			} else {
				f.assertReclaimable(t)
			}
			if events, err := f.store.Log.Read(ctx, f.sid, 3, 0); err != nil || len(events) != 0 {
				t.Fatalf("events=%d err=%v", len(events), err)
			}
			select {
			case <-f.loop.started:
				t.Fatal("unexpected decision")
			default:
			}
		})
	}
}

func TestWorkerYieldsLeaseWithOfflineOwnerAtEpochWrite(t *testing.T) {
	ctx := t.Context()
	f := newDrainSetup(t, 0)
	clk := f.store.Clock.(*clock.Fake)
	f.w.cfg.LeaseTTL = 30 * time.Second
	f.w.cfg.StepErrorBudget = 3 * time.Second
	d := memstore.New(memstore.Options{}).CoreStores().Deletions
	f.store.Deletions = d
	unavailable := errors.New("owner storage offline")
	f.w.cfg.ExecutionService = beforeEpoch{change: func() {
		f.store.Deletions = offlineOwner{d, unavailable}
	}}
	for i := range 2 {
		if _, err := f.w.Step(ctx); !errors.Is(err, unavailable) {
			t.Fatalf("attempt %d: %v", i, err)
		}
		if (f.w.lease == nil) != (i == 1) {
			t.Fatalf("attempt %d lease retained=%t", i, f.w.lease != nil)
		}
		clk.Advance(f.w.cfg.StepErrorBudget)
	}
	f.assertReclaimable(t)
}
