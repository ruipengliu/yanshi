package pgqueue_test

import (
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestMemstoreWorkQueueContract(t *testing.T) {
	runWorkqueueConformance(t, func(_ *testing.T, clk clock.Clock) workqueue.Queue {
		return memstore.New(memstore.Options{Now: clk.Now}).CoreStores().Queue
	})
}

func TestConformance(t *testing.T) {
	for _, table := range []string{pgqueue.Sessions, pgqueue.Janitor} {
		t.Run(table, func(t *testing.T) {
			runWorkqueueConformance(t, func(t *testing.T, c clock.Clock) workqueue.Queue {
				pool, _ := pgtest.Fresh(t)
				return pgqueue.New(pool, c, table).WithHorizon(time.Second)
			})
		})
	}
}
