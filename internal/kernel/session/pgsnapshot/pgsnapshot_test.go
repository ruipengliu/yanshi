package pgsnapshot_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshottest"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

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
