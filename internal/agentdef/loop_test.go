package agentdef_test

import (
	"os"
	"path/filepath"
	"testing"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
)

func TestExternalLoopDeclaration(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "day.yaml"), []byte("name: day\nversion: v1\nmodel: echo/default\nloop:\n  server: xinli-loop\n"), 0600); err != nil {
		t.Fatal(err)
	}
	reg, err := agentdef.LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	def, err := reg.Get(&v1.AgentRef{Name: "day", Version: "v1"})
	if err != nil {
		t.Fatal(err)
	}
	if def.Loop == nil || def.Loop.Server != "xinli-loop" {
		t.Fatalf("loop declaration was lost: %+v", def.Loop)
	}
}
