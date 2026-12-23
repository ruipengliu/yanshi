package memqueue_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/workqueuetest"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestConformance(t *testing.T) {
	workqueuetest.Run(t, func(_ *testing.T, c clock.Clock) workqueue.Queue { return memqueue.New(c) })
}
