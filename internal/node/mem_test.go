package node_test

import (
	"context"
	"errors"
	"testing"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/clock"
	"yanshi/internal/node"
	"yanshi/internal/node/nodetest"
)

func TestMemDirectory(t *testing.T) {
	nodetest.RunDirectory(t, func(_ *testing.T, c clock.Clock) node.Directory { return node.NewMemDirectory(c) })
}

func TestMemInbox(t *testing.T) {
	nodetest.RunInbox(t, func(*testing.T) node.Inbox { return node.NewMemInbox() })
}

func TestMemScopeCleanup(t *testing.T) {
	nodetest.RunScopeCleanup(t, func(*testing.T) (node.Directory, node.Inbox) {
		return node.NewMemStores(clock.Real{})
	})
}

func TestMemInboxDoesNotAllocateEmptyBox(t *testing.T) {
	in := node.NewMemInbox()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := in.Pending(ctx, "u", "missing"); err != nil {
		t.Fatal(err)
	}
	if err := in.Remove(ctx, "u", "missing", "call"); err != nil {
		t.Fatal(err)
	}
	if err := in.Wait(ctx, "u", "missing", 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait: %v", err)
	}
	if in.HasBox("u", "missing") {
		t.Fatal("missing Node acquired an empty Inbox")
	}
}

func TestMemDeleteScopeDropsKeysAndDoesNotReuseGeneration(t *testing.T) {
	d, in := node.NewMemStores(clock.Real{})
	ctx := t.Context()
	info := node.Info{NodeID: "device", Scope: node.Scope{BusinessLine: "bl", EndUser: "u"}}
	_, oldGen, err := d.Register(ctx, info)
	if err != nil {
		t.Fatal(err)
	}
	if err := in.Put(ctx, "u", "device", &v1.Invoke{CallId: "call"}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.DeleteScope(ctx, info.Scope); err != nil {
		t.Fatal(err)
	}
	if in.HasBox("u", "device") || d.HasGeneration("u", "device") {
		t.Fatal("deleted Node retained an Inbox or generation key")
	}
	_, gen, err := d.Register(ctx, info)
	if err != nil || gen == oldGen {
		t.Fatalf("re-register: generation %d (old %d), %v", gen, oldGen, err)
	}
	if err := d.SetOffline(ctx, "u", "device", oldGen); err != nil {
		t.Fatal(err)
	}
	if n, err := d.Get(ctx, "u", "device"); err != nil || !n.Online {
		t.Fatalf("old disconnect affected the new registration: %v, %v", n, err)
	}
}
