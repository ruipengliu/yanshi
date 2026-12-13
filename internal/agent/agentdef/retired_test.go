package agentdef

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRetiredCaptureConfiguration(t *testing.T) {
	_, err := NewRegistry(&Def{Name: "a", Version: "1", Model: "echo/any", Capabilities: []string{"captures"}})
	for _, want := range []string{"captures is retired", "ADR-0052", "MCP"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("retired capability: got %v, want %q", err, want)
		}
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.yaml"), []byte("name: a\nversion: '1'\nmodel: echo/any\nstreams: []\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDir(dir); err == nil || !strings.Contains(err.Error(), "streams") {
		t.Fatalf("retired streams declaration: %v", err)
	}
}
