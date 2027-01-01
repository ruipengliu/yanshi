package eventlog_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/eventlogtest"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestMemInputIndex(t *testing.T) {
	eventlogtest.RunInputIndex(t, func(*testing.T) eventlog.InputIndexStore {
		return memstore.New(memstore.Options{}).CoreStores().InputIndex
	})
}

func TestMemInteractionIndex(t *testing.T) {
	eventlogtest.RunInteractionIndex(t, func(*testing.T) eventlog.InteractionIndexStore {
		return memstore.New(memstore.Options{}).CoreStores().Interactions
	})
}
