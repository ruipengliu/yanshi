package pglog_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/eventlogtest"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/pginputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestWaking(t *testing.T) {
	eventlogtest.RunWaking(t, func(t *testing.T, c clock.Clock) eventlogtest.WakingStores {
		pool, n := pgtest.Fresh(t)
		inputs, interactions := pginputindex.Store{Pool: pool}, pginteraction.Store{Pool: pool}
		l := pglog.New(pool, n).WithInputIndex(inputs).WithInteractionIndex(interactions)
		q := pgqueue.New(pool, c, pgqueue.Sessions).WithNotifier(n)
		return eventlogtest.WakingStores{Log: l, Queue: q, Waking: l.Waking(q), Inputs: inputs, Interactions: interactions}
	})
}

// 同类请求还在事务中时，已经提交的满额记录足以拒绝新输入。若首次提交
// 已经成功，同一输入重试应先看到序号冲突，不能在容量锁后等到超时。
func TestAdmissionAtCapacityWhileWriterHoldsLock(t *testing.T) {
	for _, scope := range []string{"line", "user"} {
		t.Run(scope, func(t *testing.T) {
			ctx := t.Context()
			pool, n := pgtest.Fresh(t)
			q := pgqueue.New(pool, clock.Real{}, pgqueue.Sessions)
			log := pglog.New(pool, n)
			w := log.Waking(q)
			wake := func(limit int) workqueue.Wake {
				a := workqueue.Admission{MaxReady: limit}
				if scope == "user" {
					a = workqueue.Admission{UserTag: workqueue.UserTag{1}, MaxActivePerUser: limit}
				}
				return workqueue.Wake{Class: workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}, Admission: a}
			}
			const first, other = "ses_v1_000_000_first", "ses_v1_000_000_second"
			if _, err := w.AppendAndEnqueue(ctx, lifecycle.SessionOnly(first), 0, wake(1), nil, &v2.Event{}); err != nil {
				t.Fatal(err)
			}
			guard, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer guard.Rollback(ctx)
			if err := q.CheckCapacity(ctx, guard, "ses_v1_000_000_guard", wake(2)); err != nil {
				t.Fatal(err)
			}
			bounded, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			if _, err := w.AppendAndEnqueue(bounded, lifecycle.SessionOnly(other), 0, wake(1), nil, &v2.Event{}); !errors.Is(err, workqueue.ErrFull) {
				t.Fatalf("committed capacity exhausted: %v", err)
			}
			if _, err := w.AppendAndEnqueue(bounded, lifecycle.SessionOnly(first), 0, wake(1), nil, &v2.Event{}); !errors.Is(err, eventlog.ErrConflict) {
				t.Fatalf("retry at capacity: %v", err)
			}
			// 尚有名额时不能绕过持锁事务，也不能把锁等待超时改报为满额。
			wait, stop := context.WithTimeout(ctx, 100*time.Millisecond)
			defer stop()
			if _, err := w.AppendAndEnqueue(wait, lifecycle.SessionOnly(other), 0, wake(2), nil, &v2.Event{}); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, workqueue.ErrFull) {
				t.Fatalf("pending writer with room: %v", err)
			}
			if found, err := q.Contains(ctx, other); err != nil || found {
				t.Fatalf("rejected wake: queued=%t err=%v", found, err)
			}
			if events, err := log.Read(ctx, other, 0, 1); err != nil || len(events) != 0 {
				t.Fatalf("rejected wake: events=%d err=%v", len(events), err)
			}
		})
	}
}

// 多个网关共用同一数据库时，名额只随事务提交生效。回滚不能占用名额，旧快照不能绕过限制。
func TestAdmissionTransaction(t *testing.T) {
	ctx := t.Context()
	pool, n := pgtest.Fresh(t)
	q := pgqueue.New(pool, clock.Real{}, pgqueue.Sessions)
	log := pglog.New(pool, n)
	w := log.Waking(q)
	wake := workqueue.Wake{Class: workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}, Admission: workqueue.Admission{MaxReady: 1, MaxActivePerUser: 1, UserTag: workqueue.UserTag{1}}}
	const sid = "ses_v1_000_000_pending"
	appendIn := func(ctx context.Context) error {
		_, err := w.AppendAndEnqueue(ctx, lifecycle.SessionOnly(sid), 0, wake, nil, &v2.Event{})
		return err
	}
	for _, isolation := range []pgx.TxIsoLevel{pgx.ReadCommitted, pgx.RepeatableRead} {
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: isolation})
		if err != nil {
			t.Fatal(err)
		}
		err = appendIn(pg.WithTx(ctx, pool, tx))
		if rollbackErr := tx.Rollback(ctx); rollbackErr != nil {
			t.Fatal(rollbackErr)
		}
		if isolation == pgx.ReadCommitted && err != nil || isolation == pgx.RepeatableRead && (err == nil || !strings.Contains(err.Error(), "read committed")) {
			t.Fatalf("isolation %s: %v", isolation, err)
		}
		if found, err := q.Contains(ctx, sid); err != nil || found {
			t.Fatalf("rollback kept wake: %t, %v", found, err)
		}
		if rows, err := log.Read(ctx, sid, 0, 1); err != nil || len(rows) != 0 {
			t.Fatalf("rollback kept events: %d, %v", len(rows), err)
		}
	}
	if err := appendIn(ctx); err != nil {
		t.Fatalf("slot leaked after rollback: %v", err)
	}

	// 另一笔事务持有业务线锁。用户已满的提交必须直接拒绝，不能等待业务线。
	guard, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Rollback(ctx)
	line := workqueue.Wake{Class: wake.Class, Admission: workqueue.Admission{MaxReady: 2}}
	if err := q.CheckCapacity(ctx, guard, "ses_v1_000_000_guard", line); err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	wake.MaxReady = 2
	if _, err := w.AppendAndEnqueue(bounded, lifecycle.SessionOnly("ses_v1_000_000_other"), 0, wake, nil, &v2.Event{}); !errors.Is(err, workqueue.ErrFull) {
		t.Fatalf("full user blocked on business line: %v", err)
	}
}
