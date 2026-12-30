package server

import (
	"context"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

type partialBackend struct {
	storage.Backend
	mutate func(*storage.CoreStores)
}

func (p partialBackend) CoreStores() storage.CoreStores {
	c := p.Backend.CoreStores()
	if p.mutate != nil {
		p.mutate(&c)
	}
	return c
}

type basicEffectsOnly struct{ storage.EffectStore }
type basicDeletionsOnly struct{ storage.DeletionStore }

func TestBridgeExternalStorageZeroMemoryFallbackAndFailClosed(t *testing.T) {
	prov := storagetest.NewFakeProvider()
	base, err := prov.Open(t.Context(), spi.RawConfig{}, storage.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = base.Close() })

	roles := map[spi.Role]bool{
		spi.RoleGateway: true,
		spi.RoleWorker:  true,
		spi.RoleSandbox: true,
		spi.RoleJanitor: true,
	}

	// 1. Complete external backend succeeds and leaves all optional stores nil (zero silent memory fallback).
	stores, err := bridgeExternalStorage(base, clock.Real{}, spi.ProductionMode(true), roles, true)
	if err != nil {
		t.Fatalf("bridgeExternalStorage(complete) failed: %v", err)
	}
	if stores.Log == nil || stores.Waking == nil || stores.Queue == nil || stores.Deletions == nil ||
		stores.Outbox == nil || stores.Effects == nil || stores.ProposalReceipts == nil ||
		stores.Index == nil || stores.ArtifactMeta == nil || stores.ExecutionTxFactory == nil ||
		stores.JanitorQueue == nil || stores.SandboxQueue == nil {
		t.Fatal("expected all required core stores bridged")
	}
	if stores.Grants != nil || stores.Tiers != nil || stores.Consents != nil || stores.Revocations != nil ||
		stores.Usage != nil || stores.Presence != nil || stores.Push != nil || stores.Dir != nil || stores.Inbox != nil {
		t.Fatal("optional stores must remain nil on external backend (no silent wiring.Memory fallback)")
	}

	// 2. Missing required core store fails closed even in dev mode.
	for _, tc := range []struct {
		name   string
		mutate func(*storage.CoreStores)
		want   string
	}{
		{"missing Index", func(c *storage.CoreStores) { c.Index = nil }, "CoreStores.Index"},
		{"missing ArtifactMeta", func(c *storage.CoreStores) { c.ArtifactMeta = nil }, "CoreStores.ArtifactMeta"},
		{"missing Log", func(c *storage.CoreStores) { c.Log = nil }, "CoreStores.Log"},
		{"missing Effects", func(c *storage.CoreStores) { c.Effects = nil }, "CoreStores.Effects"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := bridgeExternalStorage(partialBackend{Backend: base, mutate: tc.mutate}, clock.Real{}, spi.ProductionMode(false), roles, false)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got err=%v, want containing %q", err, tc.want)
			}
		})
	}

	// 3. Production fail-closed checks: EffectLedgerStore, DeletionLifecycle, JanitorQueue, SandboxQueue.
	for _, tc := range []struct {
		name           string
		mutate         func(*storage.CoreStores)
		sandboxEnabled bool
		want           string
	}{
		{
			name:   "prod requires EffectLedgerStore",
			mutate: func(c *storage.CoreStores) { c.Effects = basicEffectsOnly{c.Effects} },
			want:   "EffectLedgerStore",
		},
		{
			name:   "prod janitor requires DeletionLifecycle",
			mutate: func(c *storage.CoreStores) { c.Deletions = basicDeletionsOnly{c.Deletions} },
			want:   "DeletionLifecycle",
		},
		{
			name:   "prod janitor requires JanitorQueue",
			mutate: func(c *storage.CoreStores) { c.JanitorQueue = nil },
			want:   "JanitorQueue",
		},
		{
			name:           "prod sandbox requires SandboxQueue",
			mutate:         func(c *storage.CoreStores) { c.SandboxQueue = nil },
			sandboxEnabled: true,
			want:           "SandboxQueue",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := bridgeExternalStorage(partialBackend{Backend: base, mutate: tc.mutate}, clock.Real{}, spi.ProductionMode(true), roles, tc.sandboxEnabled)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got err=%v, want containing %q", err, tc.want)
			}
		})
	}

	// 4. Verify non-prod minimal deletion backend fails cleanly (ErrUnsupported) rather than using memory.
	minimalDelStores, err := bridgeExternalStorage(
		partialBackend{Backend: base, mutate: func(c *storage.CoreStores) { c.Deletions = basicDeletionsOnly{c.Deletions} }},
		clock.Real{}, spi.ProductionMode(false), map[spi.Role]bool{spi.RoleGateway: true}, false,
	)
	if err != nil {
		t.Fatalf("non-prod minimal backend failed: %v", err)
	}
	if _, err := minimalDelStores.Deletions.Request(context.Background(), "req-1"); err == nil {
		t.Fatal("expected ErrUnsupported from minimal DeletionStore.Request, not silent memory fallback")
	}
}
