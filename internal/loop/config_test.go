package loop_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"yanshi/internal/loop"
)

func TestRegistrationRequiresDataPolicyAndResolvesHeaders(t *testing.T) {
	t.Setenv("YANSHI_LOOP_TEST_TOKEN", "secret")
	dir := t.TempDir()
	f := filepath.Join(dir, "xinli.yaml")
	base := "name: xinli\nbusiness_line: bl\nurl: https://example.test/step\nheaders:\n  Authorization: Bearer ${YANSHI_LOOP_TEST_TOKEN}\n"
	if err := os.WriteFile(f, []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loop.LoadDir(dir); err == nil {
		t.Fatal("registered a service without accepting context data obligations")
	}
	if err := os.WriteFile(f, []byte(base+"data_policy_accepted: true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	servers, err := loop.LoadDir(dir)
	if err != nil || len(servers) != 1 || servers[0].Headers["Authorization"] != "Bearer secret" || servers[0].Timeout <= 0 {
		t.Fatalf("registration=%v err=%v", len(servers), err)
	}
	for _, extra := range []string{"unknown: true\n", "timeout: -1s\n", "url: not-a-url\n"} {
		body := base + "data_policy_accepted: true\n" + extra
		if strings.HasPrefix(extra, "url:") {
			body = strings.Replace(body, "url: https://example.test/step\n", "", 1)
		}
		if err := os.WriteFile(f, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := loop.LoadDir(dir); err == nil {
			t.Fatalf("accepted invalid registration: %s", extra)
		}
	}
}
