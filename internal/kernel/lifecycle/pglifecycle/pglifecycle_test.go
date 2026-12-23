package pglifecycle_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/lifecycletest"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestIndex(t *testing.T) {
	lifecycletest.RunIndex(t, func(t *testing.T) lifecycle.Index {
		pool, _ := pgtest.Fresh(t)
		return pglifecycle.Index{Pool: pool}
	})
}

func TestDeletions(t *testing.T) {
	lifecycletest.RunDeletions(t, func(t *testing.T) lifecycle.Deletions {
		pool, n := pgtest.Fresh(t)
		return pglifecycle.Deletions{Pool: pool, Notifier: n}
	})
}

func TestStableDeletion(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	lifecycletest.RunStableDeletion(t, pglifecycle.Index{Pool: pool}, pglifecycle.Deletions{Pool: pool})
}
