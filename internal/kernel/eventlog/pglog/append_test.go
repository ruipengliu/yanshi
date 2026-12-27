package pglog_test

import (
	"context"
	"errors"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

type failingIndex struct {
	pginteraction.Store
	fail error
}

func (i *failingIndex) IndexAppend(ctx context.Context, sid string, after uint64, events []*v2.Event) error {
	if err := i.Store.IndexAppend(ctx, sid, after, events); err != nil {
		return err
	}
	return i.fail
}

func TestAppendRollsBackAfterIndexFailure(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	ctx := t.Context()
	id := "ses_v1_000_000_atomic"
	failure := errors.New("index failed")
	index := &failingIndex{Store: pginteraction.Store{Pool: pool}, fail: failure}
	log := pglog.New(pool, n).WithInteractionIndex(index)
	queue := pgqueue.New(pool, clock.Real{}, pgqueue.Sessions).WithNotifier(n)
	wake := workqueue.Wake{Class: workqueue.Class{BusinessLine: "biz", Priority: workqueue.Interactive}}
	env := []outbox.Envelope{{EnvelopeID: outbox.ID(id, 1, outbox.ExecutionCompleted), BusinessLine: "biz", SessionID: id, Seq: 1, Kind: outbox.ExecutionCompleted}}
	event := &v2.Event{Id: "event"}
	appendOnce := func() error {
		_, err := log.Waking(queue).AppendAndEnqueue(ctx, lifecycle.SessionOnly(id), 0, wake, env, event)
		return err
	}
	check := func(want int) {
		t.Helper()
		for _, table := range []string{"events", "interaction_index_state", "work_items", "outbox"} {
			var count int
			err := pool.QueryRow(ctx, "SELECT count(*) FROM "+table+" WHERE session_id=$1", id).Scan(&count)
			if err != nil || count != want {
				t.Fatalf("%s: rows=%d want %d, err=%v", table, count, want, err)
			}
		}
	}
	if err := appendOnce(); !errors.Is(err, failure) {
		t.Fatalf("did not preserve index failure: %v", err)
	}
	check(0)
	if event.Seq != 0 || event.SessionId != "" {
		t.Fatal("rolled back append mutated caller event")
	}
	if seq, ok := log.HeadHint(id); ok {
		t.Fatalf("published rolled back position %d", seq)
	}
	index.fail = nil
	if err := appendOnce(); err != nil {
		t.Fatal(err)
	}
	check(1)
	if event.Seq != 1 || event.SessionId != id {
		t.Fatal("committed event has wrong identity")
	}
}
