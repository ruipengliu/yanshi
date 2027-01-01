package fsblob

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestStoreProbe(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// 1. Existing directory passes.
	if err := (Store{Dir: dir}).Probe(ctx); err != nil {
		t.Fatalf("Probe(existing dir) = %v", err)
	}
	// 2. Non-existent child under existing parent passes without creating directory.
	child := filepath.Join(dir, "nested", "artifacts")
	if err := (Store{Dir: child}).Probe(ctx); err != nil {
		t.Fatalf("Probe(uncreated child) = %v", err)
	}
	if _, err := os.Stat(child); !os.IsNotExist(err) {
		t.Fatalf("Probe created directory unexpectedly: err=%v", err)
	}
	// 3. Regular file path fails closed.
	filePath := filepath.Join(dir, "not-a-dir")
	if err := os.WriteFile(filePath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := (Store{Dir: filePath}).Probe(ctx); err == nil {
		t.Fatal("Probe(regular file) succeeded, want error")
	}
}
