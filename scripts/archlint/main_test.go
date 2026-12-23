package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const fixtureModule = "github.com/example/yanshi"

func TestRepository(t *testing.T) {
	violations, err := checkImports("../..")
	if err != nil {
		t.Fatal(err)
	}
	if len(violations) > 0 {
		t.Fatalf("仓库存在分层依赖违规：\n%s", strings.Join(violations, "\n"))
	}
}

func TestForbiddenImports(t *testing.T) {
	cases := []struct {
		file    string
		imports []string
		reason  string
	}{
		{"internal/platform/clock/clock.go", []string{"internal/kernel/session"}, "违反五层单向依赖：platform (L0) 不得导入 kernel (L1)"},
		{"internal/platform/clock/clock_test.go", []string{"internal/gateway/httpapi"}, "L0 (platform) 不得反向导入上层或示例"},
		{"internal/kernel/service/svc.go", []string{"internal/gateway/httpapi"}, "L1 (kernel) 不得反向导入上层或示例"},
		{"internal/kernel/service/svc_test.go", []string{"internal/extensions/a2a"}, "L1 (kernel) 不得反向导入上层或示例"},
		{"internal/kernel/service/examples_test.go", []string{"examples/showcase-chaos"}, "L1 (kernel) 不得反向导入上层或示例"},
		{"internal/gateway/httpapi/server.go", []string{"internal/extensions/mcp"}, "违反五层单向依赖：gateway (L2) 不得导入 extensions (L3)"},
		{"internal/extensions/a2a/adapter.go", []string{"internal/testkit/sim"}, "违反五层单向依赖：extensions (L3) 不得导入 testkit (L4)"},
		{"internal/extensions/a2a/demo.go", []string{"examples/showcase-chaos"}, "内部包不得导入 examples"},
		{"cmd/yanshi/main.go", []string{"internal/testkit/sim"}, "生产命令 cmd 不得导入 testkit 或 examples"},
		{"api/jcs/jcs.go", []string{"internal/platform/clock"}, "公开契约模块 api 不得导入仓库内其他包"},
		{"sdk/go/adapter/proof.go", []string{"internal/kernel/auth"}, "公开 SDK 不得导入 internal、cmd 或 examples"},
		{"examples/demo/main.go", []string{"internal/kernel/service", "cmd/yanshi"}, "示例模块 examples 只能导入公开 api 与 sdk，不得导入内核内部包"},
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			root := t.TempDir()
			writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
			var want, imports []string
			for i, target := range tc.imports {
				importPath := fixtureModule + "/" + target
				imports = append(imports, importPath)
				want = append(want, fmt.Sprintf("%s:%d: %s（%s/%s 导入 %s）", tc.file, i+4, tc.reason, fixtureModule, filepath.ToSlash(filepath.Dir(tc.file)), importPath))
			}
			writeImportFixture(t, root, tc.file, imports...)
			checkFixture(t, root, want)
		})
	}
}

func TestAllowedImports(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	for p, imports := range map[string][]string{
		"internal/kernel/service/svc.go":     {fixtureModule + "/internal/platform/clock", fixtureModule + "/api/yanshi/v2"},
		"internal/gateway/httpapi/server.go": {fixtureModule + "/internal/platform/metrics", fixtureModule + "/internal/kernel/service"},
		"internal/extensions/a2a/http.go":    {fixtureModule + "/internal/gateway/httpapi", fixtureModule + "/sdk/go/adapter"},
		"internal/testkit/sim/sim.go":        {fixtureModule + "/internal/extensions/a2a", fixtureModule + "/internal/kernel/wiring"},
		"cmd/yanshi/main.go":                 {fixtureModule + "/internal/extensions/console", fixtureModule + "/internal/gateway/httpapi", fixtureModule + "/internal/testkit/conformance"},
		"examples/demo/main.go":              {fixtureModule + "/api/yanshi/v2", fixtureModule + "/sdk/go/adapter"},
	} {
		writeImportFixture(t, root, p, imports...)
	}
	checkFixture(t, root, nil)
}

func TestUnknownInternalDirRejected(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	writeFixture(t, root, "internal/legacy/empty.go", "package legacy\n")
	got, err := checkImports(root)
	if err != nil || len(got) != 1 || !strings.Contains(got[0], "internal/legacy") {
		t.Fatalf("预期拒绝未知 internal 顶层目录，实际: %v, %v", got, err)
	}
}

func checkFixture(t *testing.T, root string, want []string) {
	t.Helper()
	got, err := checkImports(root)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("违规诊断 = %q，预期 %q", got, want)
	}
}

func writeImportFixture(t *testing.T, root, name string, imports ...string) {
	t.Helper()
	var src strings.Builder
	src.WriteString("package fixture\n\nimport (\n")
	for _, importPath := range imports {
		fmt.Fprintf(&src, "\t_ %q\n", importPath)
	}
	src.WriteString(")\n")
	writeFixture(t, root, name, src.String())
}

func writeFixture(t *testing.T, root, name, content string) {
	t.Helper()
	p := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
