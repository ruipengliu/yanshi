package sandbox_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/sandboxtest"
)

func TestLedger(t *testing.T) {
	sandboxtest.RunLedger(t, func(*testing.T) sandbox.Ledger { return sandbox.NewMemLedger() })
}

func TestBindLedgerContextHonorsCancellation(t *testing.T) {
	l := sandbox.NewMemLedger()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	bound := sandbox.BindLedgerContext(ctx, l, "ses_v1_000_000_s1")
	if _, err := bound.Get("call-1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from bound.Get, got %v", err)
	}
	if err := sandbox.ForgetWithContext(ctx, l, "ses_v1_000_000_s1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from ForgetWithContext, got %v", err)
	}
	if err := sandbox.PruneWithContext(ctx, l, time.Now()); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from PruneWithContext, got %v", err)
	}
}
