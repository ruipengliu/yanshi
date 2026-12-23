package sandbox_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/sandboxtest"
)

func TestLedger(t *testing.T) {
	sandboxtest.RunLedger(t, func(*testing.T) sandbox.Ledger { return sandbox.NewMemLedger() })
}
