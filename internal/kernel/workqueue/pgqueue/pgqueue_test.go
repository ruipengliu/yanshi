package pgqueue_test

import (
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/workqueuetest"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestConformance(t *testing.T) {
	for _, table := range []string{pgqueue.Sessions, pgqueue.Sandboxes, pgqueue.Janitor} {
		t.Run(table, func(t *testing.T) {
			workqueuetest.Run(t, func(t *testing.T, c clock.Clock) workqueue.Queue {
				pool, _ := pgtest.Fresh(t)
				return pgqueue.New(pool, c, table).WithHorizon(time.Second)
			})
		})
	}
}
