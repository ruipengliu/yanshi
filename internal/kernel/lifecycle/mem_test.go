package lifecycle_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/lifecycletest"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestMemIndex(t *testing.T) {
	lifecycletest.RunIndex(t, func(*testing.T) lifecycle.Index {
		return memstore.New(memstore.Options{}).CoreStores().Index
	})
}

func TestMemDeletions(t *testing.T) {
	lifecycletest.RunDeletions(t, func(*testing.T) lifecycle.Deletions {
		return memstore.New(memstore.Options{}).CoreStores().Deletions
	})
}
