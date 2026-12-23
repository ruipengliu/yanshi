package memory_test

import (
	"testing"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	memory "github.com/ruipengliu/yanshi/examples/adapters/memory-pgvector"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func TestMemoryAdapterOutboxCascade(t *testing.T) {
	a := memory.NewAdapter()
	a.Save(memory.Entry{ID: "m1", BusinessLine: "clinic", EndUser: "u1", Scope: "profile", Content: "prefers morning calls"})
	a.Save(memory.Entry{ID: "m2", BusinessLine: "clinic", EndUser: "u1", Scope: "health", ConsentKind: "health", Content: "allergic to penicillin"})

	if got := a.Search("clinic", "u1", "", []string{"profile", "health"}); len(got) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(got))
	}

	// Consent revocation removes only health-scoped entries.
	n := a.ApplyOutboxEnvelope(&v2.OutboxEnvelope{
		BusinessLine: "clinic",
		EndUser:      "u1",
		Kind:         "consent_revoked",
		ConsentKind:  "health",
	})
	if n != 1 {
		t.Fatalf("expected 1 entry removed on consent_revoked, got %d", n)
	}
	if got := a.Search("clinic", "u1", "", nil); len(got) != 1 || got[0].ID != "m1" {
		t.Fatalf("unexpected remaining entries: %+v", got)
	}

	// EndUser deletion removes all remaining entries.
	n = a.ApplyOutboxEnvelope(&v2.OutboxEnvelope{
		BusinessLine: "clinic",
		EndUser:      "u1",
		Kind:         "end_user_deleted",
	})
	if n != 1 || len(a.Search("clinic", "u1", "", nil)) != 0 {
		t.Fatalf("expected all entries erased on end_user_deleted, removed=%d", n)
	}
}

func TestMemoryAdapterSaveProtectedFailClosed(t *testing.T) {
	a := memory.NewAdapter()
	a.Guard = &adapter.ProofGuard{Deduper: &adapter.MemDeduper{}}
	err := a.SaveProtected(
		t.Context(),
		&v2.DispatchRequest{
			EffectId:          "eff_mem_1",
			CapabilityId:      "mem.write",
			CapabilityVersion: "v1",
			Deadline:          timestamppb.Now(),
		},
		&v2.AdapterCapabilitySpec{
			CapabilityId:      "mem.write",
			CapabilityVersion: "v1",
			IdempotencyMode:   v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
		},
		adapter.CommandInput{EffectID: "eff_mem_1", CapabilityID: "mem.write", CapabilityVersion: "v1"},
		memory.Entry{ID: "m_blocked", BusinessLine: "clinic", EndUser: "u1", Scope: "health", Content: "should not persist"},
	)
	if err == nil {
		t.Fatal("expected SaveProtected without proof to fail closed")
	}
	if got := a.Search("clinic", "u1", "", nil); len(got) != 0 {
		t.Fatalf("expected no entries persisted on rejected write, got %+v", got)
	}
}
