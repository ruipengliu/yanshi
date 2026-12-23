package auth

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestManagedCallLimit(t *testing.T) {
	dir := t.TempDir()
	for _, val := range []string{"0", "12", "-1", ""} {
		cfg := "name: biz\n"
		if val != "" {
			cfg += "managed_call_limit: " + val + "\n"
		}
		if err := os.WriteFile(filepath.Join(dir, "biz.yaml"), []byte(cfg), 0600); err != nil {
			t.Fatal(err)
		}
		lines, err := LoadDir(dir)
		if val == "-1" {
			if err == nil {
				t.Fatal("accepted negative limit")
			}
			continue
		}
		if err != nil || len(lines) != 1 {
			t.Fatalf("limit %q: %v", val, err)
		}
		limit := lines[0].ManagedCallLimit
		if (limit == nil) != (val == "") || limit != nil && strconv.FormatInt(*limit, 10) != val {
			t.Fatalf("lost limit %q", val)
		}
	}
}
