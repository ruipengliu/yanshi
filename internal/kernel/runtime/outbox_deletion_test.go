package runtime

import (
	"context"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/memoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestExecutionFailureAfterDeletionDropsWorker(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC))
	o := memoutbox.New()
	deletions := lifecycle.NewMemDeletionsWithOutbox(o)
	log := memlog.NewWithOutbox(o)
	q := memqueue.New(clk)
	store := &session.Store{Log: log, IDs: ids.Sequential("id"), Clock: clk, Outbox: o, Deletions: deletions}

	const sid = "ses_v1_000_000_s1"
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st, sessionCreated(), &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec1"}}}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, sid, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	var marked bool
	execSvc := fakeExecService{
		build: func(ctx context.Context, st *session.State, execID string) (*v2.DecideRequest, error) {
			if !marked {
				marked = true
				if _, err := deletions.Mark(ctx, &lifecycle.Tombstone{
					SessionID: sid, BusinessLine: "bl", Reason: "service", RequestedAt: clk.Now(),
				}); err != nil {
					t.Fatal(err)
				}
			}
			return &v2.DecideRequest{SessionId: sid, ExecId: execID}, session.ErrGone
		},
	}
	w := New(Config{
		ID: "w", Store: store, Queue: q, Targets: testTargetRegistry(t),
		ExecutionLoops:   fakeLoops{loop: fakeLoop{}},
		ExecutionService: execSvc,
	})
	if did, err := w.Step(ctx); err != nil || !did {
		t.Fatalf("start epoch step: did=%v err=%v", did, err)
	}
	if did, err := w.Step(ctx); err != nil || !did {
		t.Fatalf("deleted session step: did=%v err=%v", did, err)
	}
	if w.lease != nil || w.st != nil || w.execID != "" || w.execEpoch != 0 || w.modelErrors != 0 || !w.failingSince.IsZero() {
		t.Fatal("deleted session retained worker state")
	}
	rows, err := o.List(ctx, "bl")
	if err != nil || len(rows) != 1 || rows[0] != outbox.Deleted("bl", sid, "service", "") {
		t.Fatalf("deletion envelopes=%+v err=%v", rows, err)
	}
}
