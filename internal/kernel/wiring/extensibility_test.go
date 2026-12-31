package wiring

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
)

func TestKernelCustomEndUserHolders(t *testing.T) {
	ctx := context.Background()
	stores := Memory(nil)

	var holderDeleted atomic.Bool
	var holderInvalidated atomic.Bool

	k := New(stores, Options{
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

	// 自定义 EndUserHolder 在 DeleteEndUser 时应同时触发 Invalidate 和 Delete。
	if _, err := k.Service.DeleteEndUser(ctx, "acme", "u1"); err != nil {
		t.Fatalf("DeleteEndUser: %v", err)
	}
	if !holderDeleted.Load() || !holderInvalidated.Load() {
		t.Fatalf("expected custom holder delete=%v invalidate=%v", holderDeleted.Load(), holderInvalidated.Load())
	}
}
