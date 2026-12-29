package server_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ruipengliu/yanshi/server"
)

func TestDeployK8sBaseYAMLv2ConfigsPassPreflight(t *testing.T) {
	t.Setenv("POD_IP", "10.0.0.12")
	t.Setenv("YANSHI_PEER_TOKEN", "test-peer-token")
	t.Setenv("YANSHI_S3_ACCESS_KEY", "test-ak")
	t.Setenv("YANSHI_S3_SECRET_KEY", "test-sk")
	t.Setenv("YANSHI_MODERATION_URL", "https://moderation.example.invalid/check")

	reg := newTestRegistry()
	dir := filepath.Join("..", "deploy", "k8s", "base", "configs")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read k8s configs dir: %v", err)
	}
	if len(entries) < 7 {
		t.Fatalf("expected at least 7 role YAML v2 configs, got %d", len(entries))
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := server.LoadConfigBytes(raw, "", nil, reg)
			if err != nil {
				t.Fatalf("LoadConfigBytes(%s): %v", name, err)
			}
			if name == "migrate.yaml" {
				// migrate.yaml is an ops config rather than a serving workload with KMS/moderation.
				if cfg.Strategies.Storage.Provider != "postgres" {
					t.Fatalf("migrate.yaml storage = %q, want postgres", cfg.Strategies.Storage.Provider)
				}
				return
			}
			if _, err := server.Preflight(cfg, reg); err != nil {
				t.Fatalf("Preflight(%s) failed: %v", name, err)
			}
		})
	}
}
