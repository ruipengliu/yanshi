package pglog_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/eventlogtest"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestPGInputIndex(t *testing.T) {
	eventlogtest.RunInputIndex(t, func(t *testing.T) eventlog.InputIndexStore {
		pool, _ := pgtest.Fresh(t)
		return pglog.NewInputIndex(pool)
	})
}

func TestPGInteractionIndex(t *testing.T) {
	eventlogtest.RunInteractionIndex(t, func(t *testing.T) eventlog.InteractionIndexStore {
		pool, _ := pgtest.Fresh(t)
		return pglog.NewInteractionIndex(pool)
	})
}
