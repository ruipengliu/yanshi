package target

import "testing"

func TestMemRegistryReloadPreservesRetiredVersions(t *testing.T) {
	initial, err := NewRegistry(
		&Target{
			BusinessLine: "acme",
			ID:           "agent",
			Version:      "v1",
			Default:      true,
			Decider:      DeciderEndpoint{URL: "https://example.com/v1"},
		},
		&Target{
			BusinessLine: "acme",
			ID:           "removed",
			Version:      "v1",
			Default:      true,
			Decider:      DeciderEndpoint{URL: "https://example.com/removed"},
		},
	)
	if err != nil {
		t.Fatalf("NewRegistry initial: %v", err)
	}
	if err := initial.Reload(nil); err == nil {
		t.Fatal("expected error for nil next registry")
	}

	next, err := NewRegistry(
		&Target{
			BusinessLine: "acme",
			ID:           "agent",
			Version:      "v2",
			Default:      true,
			Decider:      DeciderEndpoint{URL: "https://example.com/v2"},
		},
	)
	if err != nil {
		t.Fatalf("NewRegistry next: %v", err)
	}
	if err := initial.Reload(next); err != nil {
		t.Fatalf("Reload: %v", err)
	}

	if got, err := initial.DefaultVersion("acme", "agent"); err != nil || got != "v2" {
		t.Fatalf("DefaultVersion(agent) = (%q, %v), want (v2, nil)", got, err)
	}
	if initial.Allows("acme", "removed") {
		t.Fatal("removed target must no longer be allowed for new sessions")
	}
	if active := initial.List("acme"); len(active) != 1 || active[0].ID != "agent" || active[0].Version != "v2" {
		t.Fatalf("List(acme) = %+v, want only agent@v2", active)
	}

	oldAgent, err := initial.Resolve("acme", "agent", "v1")
	if err != nil {
		t.Fatalf("Resolve old agent@v1: %v", err)
	}
	if !oldAgent.Retired || oldAgent.Default {
		t.Fatalf("expected old agent@v1 to be retired and non-default: %+v", oldAgent)
	}
	oldRemoved, err := initial.Resolve("acme", "removed", "v1")
	if err != nil {
		t.Fatalf("Resolve old removed@v1: %v", err)
	}
	if !oldRemoved.Retired {
		t.Fatalf("expected old removed@v1 to be retired: %+v", oldRemoved)
	}
}
