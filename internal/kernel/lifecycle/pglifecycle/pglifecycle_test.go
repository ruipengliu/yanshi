package pglifecycle_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestMemIndex(t *testing.T) {
	runIndexConformance(t, func(*testing.T) lifecycle.Index {
		return memstore.New(memstore.Options{}).CoreStores().Index
	})
}

func TestMemDeletions(t *testing.T) {
	runDeletionsConformance(t, func(*testing.T) lifecycle.Deletions {
		return memstore.New(memstore.Options{}).CoreStores().Deletions
	})
}

func TestIndex(t *testing.T) {
	runIndexConformance(t, func(t *testing.T) lifecycle.Index {
		pool, _ := pgtest.Fresh(t)
		return pglifecycle.Index{Pool: pool}
	})
}

func TestDeletions(t *testing.T) {
	runDeletionsConformance(t, func(t *testing.T) lifecycle.Deletions {
		pool, n := pgtest.Fresh(t)
		return pglifecycle.Deletions{Pool: pool, Notifier: n}
	})
}

func TestStableDeletion(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	runStableDeletionConformance(t, pglifecycle.Index{Pool: pool}, pglifecycle.Deletions{Pool: pool})
}
