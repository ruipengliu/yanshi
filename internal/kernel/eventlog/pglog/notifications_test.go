package pglog_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

// 写者只持数据库事务，提交时没有进程内回调。独立监听者仍须收到所有提示。
func TestCommittedNotificationsSurviveWriterExit(t *testing.T) {
	pool, receiver := pgtest.Fresh(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	const sid = "ses_v1_000_000_private:suffix"
	writer := pg.NewNotifier(pool, nil)
	queue := pgqueue.New(pool, clock.Real{}, pgqueue.Sessions).WithNotifier(writer)
	log := pglog.New(pool, writer).Waking(queue)
	follower := pglog.New(pool, receiver)
	work, unsubscribe := receiver.Subscribe(pg.TopicWork, pgqueue.Sessions)
	defer unsubscribe()
	changes, stop := receiver.Subscribe(pg.TopicOutbox, "biz")
	defer stop()
	for _, ch := range []string{receiver.Channel(pg.TopicEvents, sid), receiver.Channel(pg.TopicWork, pgqueue.Sessions), receiver.Channel(pg.TopicOutbox, "biz")} {
		for !receiver.Listening(ch) {
			select {
			case <-ctx.Done():
				t.Fatal("listener did not start")
			case <-time.After(time.Millisecond):
			}
		}
	}
	// LISTEN 建立后有一次校准唤醒。
	for _, ch := range []<-chan struct{}{work, changes} {
		select {
		case <-ch:
		default:
		}
	}
	rollback := errors.New("abort")
	trial := func(commit bool) error {
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			wake := workqueue.Wake{Class: workqueue.Class{BusinessLine: "biz", Priority: workqueue.Interactive}}
			env := []outbox.Envelope{{EnvelopeID: outbox.ID(sid, 1, outbox.ExecutionCompleted), BusinessLine: "biz", SessionID: sid, Seq: 1, Kind: outbox.ExecutionCompleted}}
			if _, err := log.AppendAndEnqueue(pg.WithTx(ctx, pool, tx), lifecycle.SessionOnly(sid), 0, wake, env, &v2.Event{Id: "sensitive-event-id"}); err != nil {
				return err
			}
			var n int
			var payloads string
			if err := tx.QueryRow(ctx, "SELECT count(*),coalesce(string_agg(payload,','),'') FROM event_notifications").Scan(&n, &payloads); err != nil {
				return err
			}
			if n != 3 || strings.Contains(payloads, sid) || strings.Contains(payloads, "sensitive-event-id") {
				t.Fatalf("wrong notification count or exposed identifiers: %d", n)
			}
			if !commit {
				return rollback
			}
			return nil
		})
	}
	if err := trial(false); !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_notifications").Scan(&count); err != nil || count != 0 {
		t.Fatalf("notices left after rollback: %d, %v", count, err)
	}
	if _, ok := follower.HeadHint(sid); ok {
		t.Fatal("published a rolled back head")
	}
	if err := trial(true); err != nil {
		t.Fatal(err)
	}
	for _, ch := range []<-chan struct{}{work, changes} {
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal("committed notice lost")
		}
	}
	for {
		if seq, ok := follower.HeadHint(sid); ok && seq == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("committed head missing")
		case <-time.After(time.Millisecond):
		}
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_notifications").Scan(&count); err != nil || count != 0 {
		t.Fatalf("notices left after delivery: %d, %v", count, err)
	}
}
