package eventlog_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/eventlogtest"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestMemstoreEventLogContract(t *testing.T) {
	eventlogtest.Run(t, func(*testing.T) eventlog.Log {
		return memstore.New(memstore.Options{}).CoreStores().Log
	})
}

func TestMemstoreWakingContract(t *testing.T) {
	eventlogtest.RunWaking(t, func(_ *testing.T, clk clock.Clock) eventlogtest.WakingStores {
		c := memstore.New(memstore.Options{Now: clk.Now}).CoreStores()
		return eventlogtest.WakingStores{
			Log:          c.Log,
			Queue:        c.Queue,
			Waking:       c.Waking,
			Inputs:       c.InputIndex,
			Interactions: c.Interactions,
		}
	})
}
