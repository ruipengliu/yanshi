package memory_test

import (
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/examples/adapters/memory"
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
