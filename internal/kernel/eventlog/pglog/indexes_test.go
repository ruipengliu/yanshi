package pglog_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestMemInputIndex(t *testing.T) {
	runInputIndexConformance(t, func(*testing.T) storage.InputIndexStore {
		return memstore.New(memstore.Options{}).CoreStores().InputIndex
	})
}

func TestMemInteractionIndex(t *testing.T) {
	runInteractionIndexConformance(t, func(*testing.T) storage.InteractionIndexStore {
		return memstore.New(memstore.Options{}).CoreStores().Interactions
	})
}

func TestPGInputIndex(t *testing.T) {
	runInputIndexConformance(t, func(t *testing.T) storage.InputIndexStore {
		pool, _ := pgtest.Fresh(t)
		return pglog.NewInputIndex(pool)
	})
}

func TestPGInteractionIndex(t *testing.T) {
	runInteractionIndexConformance(t, func(t *testing.T) storage.InteractionIndexStore {
		pool, _ := pgtest.Fresh(t)
		return pglog.NewInteractionIndex(pool)
	})
}
