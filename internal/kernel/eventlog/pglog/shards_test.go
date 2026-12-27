package pglog_test

import (
	"context"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestWakingRejectsAnotherDatabase(t *testing.T) {
	p0, n0 := pgtest.FreshDatabase(t)
	p1, _ := pgtest.FreshDatabase(t)
	log := pglog.New(p0, n0)
	queue := pgqueue.New(p1, clock.Real{}, pgqueue.Sessions)
	if _, err := log.Waking(queue).AppendAndEnqueue(context.Background(), lifecycle.SessionOnly("s"), 0, workqueue.Wake{}, nil, &v2.Event{}); err == nil {
		t.Fatal("cross-database waking accepted")
	}
	if rows, err := log.Read(context.Background(), "s", 0, 10); err != nil || len(rows) != 0 {
		t.Fatal("rejected waking wrote events")
	}
	if has, err := queue.Contains(context.Background(), "s"); err != nil || has {
		t.Fatal("rejected waking enqueued work")
	}
}
