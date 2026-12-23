package pgsnapshot_test

import (
	"testing"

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
