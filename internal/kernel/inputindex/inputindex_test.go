package inputindex_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/inputindextest"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/pginputindex"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestStores(t *testing.T) {
	t.Run("Memory", func(t *testing.T) {
		inputindextest.Run(t, func(*testing.T) inputindex.Store { return inputindex.NewMem() })
	})
	t.Run("Postgres", func(t *testing.T) {
		inputindextest.Run(t, func(t *testing.T) inputindex.Store {
			pool, _ := pgtest.Fresh(t)
			return pginputindex.Store{Pool: pool}
		})
	})
}
