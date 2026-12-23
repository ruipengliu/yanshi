package pgsandbox_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/pgsandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/sandboxtest"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestLedger(t *testing.T) {
	sandboxtest.RunLedger(t, func(t *testing.T) sandbox.Ledger {
		pool, _ := pgtest.Fresh(t)
		return pgsandbox.Ledger{Pool: pool}
	})
}

func TestActivity(t *testing.T) {
	sandboxtest.RunActivity(t, func(t *testing.T) sandbox.Activity {
		pool, _ := pgtest.Fresh(t)
		return pgsandbox.Activity{Pool: pool}
	})
}
