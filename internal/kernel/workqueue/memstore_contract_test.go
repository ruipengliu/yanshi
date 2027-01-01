package workqueue_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/workqueuetest"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestMemstoreWorkQueueContract(t *testing.T) {
	workqueuetest.Run(t, func(_ *testing.T, clk clock.Clock) workqueue.Queue {
		return memstore.New(memstore.Options{Now: clk.Now}).CoreStores().Queue
	})
}
