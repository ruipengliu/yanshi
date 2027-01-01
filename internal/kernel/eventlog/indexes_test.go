package eventlog_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/eventlogtest"
)

func TestMemInputIndex(t *testing.T) {
	eventlogtest.RunInputIndex(t, func(*testing.T) eventlog.InputIndexStore {
		return eventlog.NewMemInputIndex()
	})
}

func TestMemInteractionIndex(t *testing.T) {
	eventlogtest.RunInteractionIndex(t, func(*testing.T) eventlog.InteractionIndexStore {
		return eventlog.NewMemInteractionIndex()
	})
}
