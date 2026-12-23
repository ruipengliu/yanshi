package pglog_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/eventlogtest"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestConformance(t *testing.T) {
	eventlogtest.Run(t, func(t *testing.T) eventlog.Log { return pglog.New(pgtest.Fresh(t)) })
}
