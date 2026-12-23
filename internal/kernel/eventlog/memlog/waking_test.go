package memlog_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/eventlogtest"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestWaking(t *testing.T) {
	eventlogtest.RunWaking(t, func(_ *testing.T, c clock.Clock) eventlogtest.WakingStores {
		l, q := memlog.New(), memqueue.New(c)
		return eventlogtest.WakingStores{Log: l, Queue: q, Waking: l.Waking(q), Inputs: l.InputIndex(), Interactions: l.InteractionIndex()}
	})
}
