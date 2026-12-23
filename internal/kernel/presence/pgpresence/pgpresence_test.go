package pgpresence_test

import (
	"context"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/presence/pgpresence"
	"github.com/ruipengliu/yanshi/internal/kernel/presence/presencetest"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestStore(t *testing.T) {
	presencetest.Run(t, func(t *testing.T) presence.Store {
		pool, n := pgtest.Fresh(t)
		return pgpresence.Store{Pool: pool, Notifier: n}
	})
}

func TestDisconnectAfterSessionDeletionDoesNotRecreateVersion(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	s := pgpresence.Store{Pool: pool, Notifier: n}
	e := &presence.Entry{SessionID: "ses_v1_000_000_s", ConnID: "old", Expires: time.Now().Add(time.Minute)}
	if err := s.Put(ctx, e); err != nil {
		t.Fatal(err)
	}
	// 将最终清扫停在删除正文后、删除版本前。pg_locks 里的等待证明语句已到闸门。
	if _, err := pool.Exec(ctx, `
		CREATE FUNCTION hold_presence_delete() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(7135701); RETURN NULL; END; $$;
		CREATE TRIGGER hold_presence_delete AFTER DELETE ON presence
			FOR EACH STATEMENT EXECUTE FUNCTION hold_presence_delete()`); err != nil {
		t.Fatal(err)
	}
	gate, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Release()
	if _, err := gate.Exec(ctx, `SELECT pg_advisory_lock(7135701)`); err != nil {
		t.Fatal(err)
	}
	defer gate.Exec(t.Context(), `SELECT pg_advisory_unlock(7135701)`)
	done := make(chan error, 1)
	go func() { done <- s.DeleteSession(ctx, e.SessionID) }()
	for {
		var waiting bool
		if err := gate.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND objid = 7135701 AND NOT granted
		)`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("DeleteSession returned before the gate: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	late := *e
	late.ConnID = "late"
	if err := s.Put(ctx, &late); err != nil {
		t.Fatal(err)
	}
	if _, err := gate.Exec(ctx, `SELECT pg_advisory_unlock(7135701)`); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if rows, v, err := s.List(ctx, e.SessionID, time.Time{}); err != nil || len(rows) != 1 || rows[0].ConnID != late.ConnID || v != 0 {
		t.Fatalf("after sweep: %v, version %d, %v", rows, v, err)
	}
	if err := s.Remove(ctx, late.SessionID, late.ConnID); err != nil {
		t.Fatal(err)
	}
	var versions int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM presence_versions WHERE session_id = $1`, e.SessionID).Scan(&versions); err != nil || versions != 0 {
		t.Fatalf("disconnect left %d version rows: %v", versions, err)
	}
}
