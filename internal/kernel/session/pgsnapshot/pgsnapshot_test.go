package pgsnapshot_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshottest"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestGetInExecutionTransaction(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	s := pgsnapshot.Store{Pool: pool}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const id = "ses_v1_000_000_tx"
	if err := s.Put(ctx, &v2.SessionSnapshot{SessionId: id, Seq: 1}); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "execution:"+id); err != nil {
		t.Fatal(err)
	}
	txCtx := pg.WithTx(ctx, pool, tx)
	if err := s.Put(txCtx, &v2.SessionSnapshot{SessionId: id, Seq: 2}); err == nil || !strings.Contains(err.Error(), "another pool") {
		t.Fatalf("Put inside execution tx = %v, want pool error", err)
	}
	if err := s.Delete(txCtx, id); err == nil || !strings.Contains(err.Error(), "another pool") {
		t.Fatalf("Delete inside execution tx = %v, want pool error", err)
	}
	if snap, err := s.Get(txCtx, id); err != nil || snap.GetSeq() != 1 {
		t.Fatalf("Get = %v, %v", snap, err)
	}
	// 外层事务仍持有执行锁，另一连接的删除应能完成，下一条语句应看到删除。
	if err := s.Delete(ctx, id); err != nil {
		t.Fatal(err)
	}
	if snap, err := s.Get(txCtx, id); err != nil || snap != nil {
		t.Fatalf("Get after Delete = %v, %v", snap, err)
	}
	// 仅本事务可见的损坏快照用于确认 Get 沿用了同一连接。
	if _, err := tx.Exec(ctx, `INSERT INTO session_snapshots(session_id, seq, data) VALUES ($1, 2, $2)`, id, []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(txCtx, id); !errors.Is(err, session.ErrSnapshotCorrupt) {
		t.Fatalf("corrupt snapshot = %v", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL search_path = pg_catalog`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(txCtx, id); err == nil || errors.Is(err, session.ErrSnapshotCorrupt) {
		t.Fatalf("expected SQL error, got %v", err)
	}
	if _, err := tx.Exec(ctx, `SELECT 1`); err != nil {
		t.Fatalf("snapshot query aborted outer transaction: %v", err)
	}
}

func TestStore(t *testing.T) {
	snapshottest.Run(t, func(t *testing.T) session.Snapshots {
		pool, _ := pgtest.Fresh(t)
		return pgsnapshot.Store{Pool: pool}
	})
}

func TestSnapshotDeletionBarrier(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	d := pglifecycle.Deletions{Pool: pool, Notifier: n}
	snapshottest.RunDeletionBarrier(t, pgsnapshot.Store{Pool: pool}, d, func(t *testing.T, id string) {
		t.Helper()
		var count int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM session_snapshots WHERE session_id = $1`, id).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Errorf("session_snapshots after Complete: %d rows", count)
		}
	})
}
