package wiring

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
)

func TestKernelCustomRevocationChecksAndEndUserHolders(t *testing.T) {
	ctx := context.Background()
	stores := Memory(nil)

	var crmRevoked atomic.Bool
	crmRevoked.Store(true)
	var holderDeleted atomic.Bool
	var holderInvalidated atomic.Bool

	overrideCalled := false
	k := New(stores, Options{
		Security: SecurityOptions{
			RevocationChecks: map[string]revocation.SourceCheck{
				"crm.customer": func(_ context.Context, bl, eu string, src summary.SourceVersion) (bool, string, error) {
					if bl == "acme" && eu == "u1" && src.ID == "cust-1" && crmRevoked.Load() {
						return true, "crm_revoked", nil
					}
					return false, "", nil
				},
				"consent": func(context.Context, string, string, summary.SourceVersion) (bool, string, error) {
					overrideCalled = true
					return false, "", nil
				},
				"missing.check": nil,
			},
		},
		EndUserData: []lifecycle.EndUserHolder{
			{
				Name: "custom_crm",
				Delete: func(_ context.Context, bl, eu string) error {
					if bl == "acme" && eu == "u1" {
						holderDeleted.Store(true)
					}
					return nil
				},
				Invalidate: func(bl, eu string) {
					if bl == "acme" && eu == "u1" {
						holderInvalidated.Store(true)
					}
				},
			},
		},
	})

	// 自定义检查应拦截被撤回的来源。
	revoked, reason, err := k.Service.RevocationChecker.IsRevoked(ctx, "acme", "u1", []summary.SourceVersion{
		{Kind: "crm.customer", ID: "cust-1", Epoch: 1},
	})
	if err != nil || !revoked || reason != "crm_revoked" {
		t.Fatalf("expected custom revocation block, got revoked=%v reason=%q err=%v", revoked, reason, err)
	}
	crmRevoked.Store(false)
	revoked, reason, err = k.Service.RevocationChecker.IsRevoked(ctx, "acme", "u1", []summary.SourceVersion{
		{Kind: "crm.customer", ID: "cust-1", Epoch: 1},
	})
	if err != nil || revoked || reason != "" {
		t.Fatalf("expected custom revocation allow, got revoked=%v reason=%q err=%v", revoked, reason, err)
	}

	// nil 检查回调必须安全失败。
	revoked, reason, err = k.Service.RevocationChecker.IsRevoked(ctx, "acme", "u1", []summary.SourceVersion{
		{Kind: "missing.check", ID: "x", Epoch: 1},
	})
	if err != nil || !revoked || reason != "revocation_check_unconfigured" {
		t.Fatalf("expected nil custom check to fail closed, got revoked=%v reason=%q err=%v", revoked, reason, err)
	}

	// 不可覆盖内置 consent 检查。
	_, _, _ = k.Service.RevocationChecker.IsRevoked(ctx, "acme", "u1", []summary.SourceVersion{
		{Kind: "consent", ID: "memory", Epoch: 1},
	})
	if overrideCalled {
		t.Fatal("custom RevocationChecks must not override built-in consent check")
	}

	// 自定义 EndUserHolder 在 DeleteEndUser 时应同时触发 Invalidate 和 Delete。
	if _, err := k.Service.DeleteEndUser(ctx, "acme", "u1"); err != nil {
		t.Fatalf("DeleteEndUser: %v", err)
	}
	if !holderDeleted.Load() || !holderInvalidated.Load() {
		t.Fatalf("expected custom holder delete=%v invalidate=%v", holderDeleted.Load(), holderInvalidated.Load())
	}
}
