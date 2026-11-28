package pgpresence_test

import (
	"context"
	"testing"
	"time"

	"yanshi/internal/pg"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/presence"
	"yanshi/internal/presence/pgpresence"
	"yanshi/internal/presence/presencetest"
)

func TestStore(t *testing.T) {
	presencetest.Run(t, func(t *testing.T) presence.Store {
		pool, n := pgtest.Fresh(t)
		return pgpresence.Store{Pool: pool, Notifier: n}
	})
}

func TestRemoveDoesNotRecreatePresenceVersion(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	ctx := t.Context()
	s := pgpresence.Store{Pool: pool, Notifier: n}
	e := &presence.Entry{SessionID: "ses_v1_000_000_s", ConnID: "c", Expires: time.Now().Add(time.Minute)}
	if err := s.Put(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteSession(ctx, e.SessionID); err != nil {
		t.Fatal(err)
	}
	assertNoRows := func() {
		t.Helper()
		var records, versions int
		err := pool.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM presence WHERE session_id = $1),
			       (SELECT count(*) FROM presence_versions WHERE session_id = $1)`, e.SessionID).Scan(&records, &versions)
		if err != nil || records != 0 || versions != 0 {
			t.Fatalf("presence rows = %d, version rows = %d, %v", records, versions, err)
		}
	}
	assertNoRows()
	// DeleteSession 可在删除正文后、删除版本前遇到迟到 Put，随后断线再移除该正文。
	if _, err := pool.Exec(ctx, `
		INSERT INTO presence (session_id, conn_id, device_id, label, kind, focused, expires_at)
		VALUES ($1, $2, 'device', 'label', 'desktop', false, $3)`, e.SessionID, e.ConnID, e.Expires); err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for !n.Ready() {
		select {
		case <-waitCtx.Done():
			t.Fatal(waitCtx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if err := n.WaitFor(waitCtx, pg.TopicPresence, e.SessionID, func(context.Context) (bool, error) { return true, nil }); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Wait(waitCtx, e.SessionID, 0) }()
	time.Sleep(30 * time.Millisecond)
	if err := s.Remove(ctx, e.SessionID, e.ConnID); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("withdrawal with no stored version did not wake Wait(0): %v", err)
	}
	assertNoRows()
}
