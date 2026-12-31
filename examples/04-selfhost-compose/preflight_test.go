package selfhostexample_test

import (
	"os"
	"testing"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/server/builtins"
)

// TestSelfhostExampleConfigPassesProductionPreflight guards yanshi.selfhost.yaml
// in CI so the self-hosted reference deployment never drifts from production preflight rules.
func TestSelfhostExampleConfigPassesProductionPreflight(t *testing.T) {
	t.Setenv("YANSHI_S3_ACCESS_KEY_ID", "ci-access-key")
	t.Setenv("YANSHI_S3_SECRET_ACCESS_KEY", "ci-secret-key")

	reg := server.NewRegistry()
	builtins.RegisterAll(reg)
	raw, err := os.ReadFile("yanshi.selfhost.yaml")
	if err != nil {
		t.Fatalf("read yanshi.selfhost.yaml: %v", err)
	}
	cfg, err := server.LoadConfigBytes(raw, "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes: %v", err)
	}
	if cfg.Profile != builtins.SelfhostProfileName || !cfg.IsProduction() {
		t.Fatalf("expected production selfhost profile, got profile=%q prod=%v", cfg.Profile, cfg.IsProduction())
	}
	if _, err := server.Preflight(cfg, reg); err != nil {
		t.Fatalf("Preflight failed: %v", err)
	}
}
