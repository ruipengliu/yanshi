package pglog_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func ev(id string) *v1.Event {
	return &v1.Event{Id: id, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r"}}}
}

func eventIDs(es []*v1.Event) []string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.GetId()
	}
	return out
}

func appendEvents(ctx context.Context, tx storage.SessionTx, scope storage.Scope, expected uint64, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	res, err := tx.Transact(ctx, scope, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			ExpectedSeq: expected,
			Events:      events,
			Outbox:      envelopes,
		}, nil
	})
	return res.HeadSeq, err
}

func appendAndEnqueue(ctx context.Context, tx storage.SessionTx, scope storage.Scope, expected uint64, wake storage.Wake, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	w := wake
	res, err := tx.Transact(ctx, scope, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			ExpectedSeq: expected,
			Events:      events,
			Outbox:      envelopes,
			Wake:        &w,
		}, nil
	})
	return res.HeadSeq, err
}

func runEventLogConformance(t *testing.T, newStores func(t *testing.T) (eventlog.Log, storage.SessionTx)) {
	ctx := context.Background()

	t.Run("AppendAssignsContiguousSeq", func(t *testing.T) {
		l, tx := newStores(t)
		head, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, nil, ev("a"), ev("b"))
		if err != nil || head != 2 {
			t.Fatalf("append = %d, %v", head, err)
		}
		head, err = appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 2, nil, ev("c"))
		if err != nil || head != 3 {
			t.Fatalf("append = %d, %v", head, err)
		}
		got, err := eventlog.ReadAll(ctx, l, "ses_v1_000_000_s", 0)
		if err != nil {
			t.Fatal(err)
		}
		for i, e := range got {
			if e.GetSeq() != uint64(i+1) || e.GetSessionId() != "ses_v1_000_000_s" {
				t.Fatalf("event %d has seq %d session %q", i, e.GetSeq(), e.GetSessionId())
			}
		}
		if g := eventIDs(got); len(g) != 3 || g[0] != "a" || g[2] != "c" {
			t.Fatalf("read %v", g)
		}
	})

	t.Run("AppendConflictIsAtomic", func(t *testing.T) {
		l, tx := newStores(t)
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		for _, expected := range []uint64{0, 2} {
			if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), expected, nil, ev("x"), ev("y")); !errors.Is(err, eventlog.ErrConflict) && !errors.Is(err, storage.ErrConflict) {
				t.Fatalf("expected=%d: err = %v, want ErrConflict", expected, err)
			}
		}
		got, _ := eventlog.ReadAll(ctx, l, "ses_v1_000_000_s", 0)
		if len(got) != 1 {
			t.Fatalf("conflicting append leaked events: %v", eventIDs(got))
		}
	})

	// 冲突的追加不改动调用方的事件：调用方同步后以同一批事件重试（session.Store 的冲突重试）。
	t.Run("ConflictLeavesEventsUntouched", func(t *testing.T) {
		_, tx := newStores(t)
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		x := ev("x")
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, nil, x); !errors.Is(err, eventlog.ErrConflict) && !errors.Is(err, storage.ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict", err)
		}
		if x.GetSeq() != 0 || x.GetSessionId() != "" {
			t.Fatalf("failed append set seq %d session %q", x.GetSeq(), x.GetSessionId())
		}
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 1, nil, x); err != nil {
			t.Fatal(err)
		}
		if x.GetSeq() != 2 || x.GetSessionId() != "ses_v1_000_000_s" {
			t.Fatalf("append set seq %d session %q, want 2 s", x.GetSeq(), x.GetSessionId())
		}
	})

	t.Run("SessionsAreIndependent", func(t *testing.T) {
		l, tx := newStores(t)
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s1"), 0, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s2"), 0, nil, ev("b")); err != nil {
			t.Fatal(err)
		}
		got, _ := eventlog.ReadAll(ctx, l, "ses_v1_000_000_s2", 0)
		if g := eventIDs(got); len(g) != 1 || g[0] != "b" {
			t.Fatalf("s2 = %v", g)
		}
	})

	t.Run("ReadAfterAndLimit", func(t *testing.T) {
		l, tx := newStores(t)
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, nil, ev("a"), ev("b"), ev("c"), ev("d")); err != nil {
			t.Fatal(err)
		}
		got, _ := l.Read(ctx, "ses_v1_000_000_s", 1, 2)
		if g := eventIDs(got); len(g) != 2 || g[0] != "b" || g[1] != "c" {
			t.Fatalf("read = %v", g)
		}
		got, _ = l.Read(ctx, "ses_v1_000_000_s", 4, 0)
		if len(got) != 0 {
			t.Fatalf("read past head = %v", eventIDs(got))
		}
		got, _ = l.Read(ctx, "ses_v1_000_000_missing", 0, 0)
		if len(got) != 0 {
			t.Fatalf("read missing session = %v", eventIDs(got))
		}
	})

	t.Run("AppendedEventsAreNotAliased", func(t *testing.T) {
		l, tx := newStores(t)
		e := ev("a")
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, nil, e); err != nil {
			t.Fatal(err)
		}
		e.Id = "mutated"
		got, _ := eventlog.ReadAll(ctx, l, "ses_v1_000_000_s", 0)
		if got[0].GetId() != "a" {
			t.Fatalf("stored event changed after caller mutation")
		}
	})

	t.Run("WaitWakesOnAppend", func(t *testing.T) {
		l, tx := newStores(t)
		var wg sync.WaitGroup
		wg.Add(1)
		var head uint64
		var werr error
		go func() {
			defer wg.Done()
			c, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			head, werr = l.Wait(c, "ses_v1_000_000_s", 0)
		}()
		time.Sleep(10 * time.Millisecond)
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		if werr != nil || head != 1 {
			t.Fatalf("wait = %d, %v", head, werr)
		}
	})

	t.Run("WaitReturnsImmediatelyWhenBehind", func(t *testing.T) {
		l, tx := newStores(t)
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		head, err := l.Wait(ctx, "ses_v1_000_000_s", 0)
		if err != nil || head != 1 {
			t.Fatalf("wait = %d, %v", head, err)
		}
	})

	t.Run("RejectsUnserializableEvents", func(t *testing.T) {
		l, tx := newStores(t)
		bad := &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r\xff"}}}
		if _, err := appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, nil, ev("a"), bad); err == nil {
			t.Fatal("accepted an event with invalid UTF-8")
		}
		if got, _ := eventlog.ReadAll(ctx, l, "ses_v1_000_000_s", 0); len(got) != 0 {
			t.Fatalf("partial append: %d events", len(got))
		}
	})

	t.Run("DeleteRemovesOnlyThatSession", func(t *testing.T) {
		l, tx := newStores(t)
		_, _ = appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, nil, ev("a"), ev("b"))
		_, _ = appendEvents(ctx, tx, lifecycle.SessionOnly("ses_v1_000_000_other"), 0, nil, ev("x"))
		if err := l.Delete(ctx, "ses_v1_000_000_s"); err != nil {
			t.Fatal(err)
		}
		if got, _ := eventlog.ReadAll(ctx, l, "ses_v1_000_000_s", 0); len(got) != 0 {
			t.Fatalf("deleted session still has %d events", len(got))
		}
		if got, _ := eventlog.ReadAll(ctx, l, "ses_v1_000_000_other", 0); len(got) != 1 {
			t.Fatal("delete touched another session")
		}
		if err := l.Delete(ctx, "ses_v1_000_000_s"); err != nil {
			t.Fatalf("delete is not idempotent: %v", err)
		}
	})

	t.Run("WaitHonorsContext", func(t *testing.T) {
		l, _ := newStores(t)
		c, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		defer cancel()
		if _, err := l.Wait(c, "ses_v1_000_000_s", 0); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wait err = %v", err)
		}
	})
}
