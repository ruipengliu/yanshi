package e2e

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestConsoleScenarios 验证纯 L0 v2 控制台（/console）的自动化多端与故障注入场景对真实网关全部通过。
func TestConsoleScenarios(t *testing.T) {
	if os.Getenv("YANSHI_TEST_NODE") == "" {
		t.Skip("YANSHI_TEST_NODE not set")
	}
	t.Parallel()
	script, err := filepath.Abs("../../extensions/console/testdata/run-scenarios.mjs")
	if err != nil {
		t.Fatal(err)
	}
	e := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "--disable-warning=MODULE_TYPELESS_PACKAGE_JSON", script)
	cmd.Env = append(os.Environ(),
		"YANSHI_URL="+e.connURL(),
		"YANSHI_HTTP="+e.srv.URL,
		"YANSHI_BUSINESS_LINE=bl",
		"YANSHI_TARGET=dev",
		"YANSHI_HELPER=helper",
		"YANSHI_USER_A=ca", "YANSHI_TOKEN_A="+mustSign("ca"),
		"YANSHI_USER_B=cb", "YANSHI_TOKEN_B="+mustSign("cb"),
	)
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.HasSuffix(strings.TrimSpace(string(out)), "ok") {
		t.Fatalf("console scenarios failed: %v\n%s", err, out)
	}
	t.Logf("%s", out)
}
