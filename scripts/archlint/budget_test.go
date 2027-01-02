package main

import (
	"strings"
	"testing"
)

func TestBudgetRatchetRejectsOverflow(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	writeFixture(t, root, budgetRelPath, `{
  "max_http_routes": 1,
  "max_event_oneof_variants": 1,
  "max_spi_exported_symbols": 2,
  "max_sdk_go_exported_symbols": 1,
  "max_yaml_config_keys": 1,
  "max_kernel_non_test_loc": 5,
  "max_core_non_test_loc": 3
}`)
	writeFixture(t, root, "proto/yanshi/v1/control_routes.proto", "path: \"/a\"\npath: \"/b\"\n")
	writeFixture(t, root, "proto/yanshi/v1/event.proto", "oneof payload {\n  Foo a = 1;\n  Bar b = 2;\n}\n")
	writeFixture(t, root, "spi/x/x.go", "package x\ntype A interface { M1(); M2() }\n")
	writeFixture(t, root, "sdk/go/x/x.go", "package x\nfunc F1() {}\nfunc F2() {}\n")
	writeFixture(t, root, "server/cfg.go", "package server\ntype C struct {\n\tA string `yaml:\"a\"`\n\tB string `yaml:\"b\"`\n}\n")
	writeFixture(t, root, "internal/kernel/core/core.go", "package core\n\n// 1\n// 2\n// 3\n// 4\n")

	got, err := checkArchitecture(root)
	if err != nil {
		t.Fatal(err)
	}
	wantSubstrings := []string{
		"max_http_routes",
		"max_event_oneof_variants",
		"max_spi_exported_symbols",
		"max_sdk_go_exported_symbols",
		"max_yaml_config_keys",
		"max_kernel_non_test_loc",
		"max_core_non_test_loc",
	}
	joined := strings.Join(got, "\n")
	for _, want := range wantSubstrings {
		if !strings.Contains(joined, want) {
			t.Fatalf("预期报告预算超限 %q，实际诊断:\n%s", want, joined)
		}
	}
}

func TestPureCoreForbiddenImports(t *testing.T) {
	cases := []struct {
		name    string
		imports []string
		want    string
	}{
		{"storage", []string{fixtureModule + "/spi/storage"}, "纯核心包 internal/kernel/core 仅允许导入标准库与 api"},
		{"platform", []string{fixtureModule + "/internal/platform/tracing"}, "纯核心包 internal/kernel/core 仅允许导入标准库与 api"},
		{"context", []string{"context"}, "纯核心包 internal/kernel/core 禁止导入 IO、网络、日志或 context 包"},
		{"os", []string{"os"}, "纯核心包 internal/kernel/core 禁止导入 IO、网络、日志或 context 包"},
		{"thirdparty", []string{"github.com/jackc/pgx/v5"}, "纯核心包 internal/kernel/core 仅允许标准库、api 与纯内存数据结构"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
			writeImportFixture(t, root, "internal/kernel/core/bad.go", tc.imports...)
			got, err := checkArchitecture(root)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || !strings.Contains(got[0], tc.want) {
				t.Fatalf("期望命中纯核心禁令 %q，实际: %v", tc.want, got)
			}
		})
	}
}

func TestPureCoreAllowedImports(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	writeImportFixture(t, root, "internal/kernel/core/ok.go",
		"errors",
		"time",
		"google.golang.org/protobuf/proto",
		fixtureModule+"/api/yanshi/v1",
		fixtureModule+"/api/jcs",
	)
	checkFixture(t, root, nil)
}

func TestCoreCannotImportOptionalCapabilities(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	writeImportFixture(t, root, "internal/kernel/service/bad.go",
		fixtureModule+"/internal/kernel/outbox",
	)
	writeImportFixture(t, root, "internal/kernel/eventlog/bad.go",
		fixtureModule+"/internal/kernel/node",
	)
	writeImportFixture(t, root, "spi/memstore/bad.go",
		"os",
	)
	got, err := checkArchitecture(root)
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(got, "\n")
	for _, want := range []string{
		"核心内核包不得反向依赖可选能力模块",
		"纯内存参考引擎 spi/memstore 不得依赖磁盘或系统调用",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("期望命中规则 %q，实际诊断:\n%s", want, joined)
		}
	}
}

func TestPureCoreProductLiteralsRejected(t *testing.T) {
	cases := []struct {
		name string
		lit  string
		want string
	}{
		{"mcp", `"mcp_"`, `产品前缀字面量 "mcp_"`},
		{"sbx", `"sbx_demo"`, `产品前缀字面量 "sbx_"`},
		{"agent", `"@agent/child"`, `产品前缀字面量 "@agent"`},
		{"sandbox", `"sandbox"`, `产品字面量 "sandbox"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := fixture(t, "internal/kernel/core/bad.go", "const bad = "+tc.lit)
			if len(got) != 1 || !strings.Contains(got[0], tc.want) {
				t.Fatalf("期望命中纯核心产品字面量禁令 %q，实际: %v", tc.want, got)
			}
		})
	}
	if got := fixture(t, "internal/kernel/core/ok_test.go", `const ok = "mcp_sandbox"`); len(got) != 0 {
		t.Fatalf("测试文件不应命中纯核心产品字面量禁令，实际: %v", got)
	}
}
