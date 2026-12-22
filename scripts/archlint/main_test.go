package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const fixtureModule = "example.com/yanshi/v2"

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
	l1Storage := []string{
		"internal/pg", "internal/eventlog/replay", "internal/workqueue", "internal/effect/reconcile",
		"internal/lifecycle", "internal/janitor", "internal/shard", "internal/session", "internal/inputindex", "internal/interaction", "internal/summary/pgsummary", "internal/revocation/pgrevocation", "internal/policy/sub",
	}
	adapterStorage := []string{
		"internal/pg/migrate", "internal/eventlog", "internal/workqueue/queue", "internal/lifecycle",
		"internal/janitor", "internal/shard", "internal/session", "internal/inputindex", "internal/interaction", "internal/summary/pgsummary", "internal/revocation/pgrevocation", "internal/policy/sub",
	}
	l1Imports := []string{"internal/agent", "sdk/go/orchestrator/replay"}
	type importCase struct {
		file    string
		imports []string
		reason  string
	}
	cases := []importCase{
		{"internal/call/call.go", []string{"internal/agent/callorch"}, "L0 核心不得导入 L1"},
		{"internal/call/calltask/delivery.go", []string{"internal/agent/callorch"}, "L0 核心不得导入 L1"},
		{"internal/speech/speech.go", []string{"internal/agent/readaloud"}, "L0 核心不得导入 L1"},
		{"internal/agent/callorch/watch.go", l1Storage, "L1 不得导入 L0 底层存储与裁决包"},
		{"internal/agent/memory/service.go", []string{"internal/app", "internal/service", "internal/runtime", "internal/httpapi", "internal/memory/pgmemory"}, "L1 记忆策略须经内核记忆接口访问运行时与存储"},
		{"internal/agent/readaloud/reply.go", l1Storage, "L1 不得导入 L0 底层存储与裁决包"},
		{"internal/agent/callorch/task.go", []string{"internal/service"}, "L1 渲染与通话策略不得导入 L0 服务"},
		{"internal/agent/callhistory/history.go", l1Storage, "L1 不得导入 L0 底层存储与裁决包"},
		{"internal/agent/callhistory/facts.go", []string{"internal/service"}, "L1 渲染与通话策略不得导入 L0 服务"},
		{"internal/agent/readaloud/review.go", []string{"internal/service/sub"}, "L1 渲染与通话策略不得导入 L0 服务"},
		{"internal/service/cards.go", []string{"internal/agent/card", "internal/agent/askuser"}, "L0 核心不得导入 L1"},
		{"internal/capability/catalog.go", []string{"internal/agent/askuser"}, "L0 核心不得导入 L1"},
		{"internal/feed/feed.go", []string{"internal/agent/card"}, "L0 核心不得导入 L1"},
		{"internal/agent/card/card.go", []string{"internal/service", "internal/feed", "internal/httpapi"}, "L1 交互策略不得依赖入口身份、提交或投影实现"},
		{"internal/agent/askuser/askuser.go", []string{"internal/auth", "internal/runtime", "internal/channel"}, "L1 交互策略不得依赖入口身份、提交或投影实现"},
		{"internal/agent/capture/page.go", []string{"internal/service"}, "L1 渲染与通话策略不得导入 L0 服务"},
		{"internal/modelgw/gateway.go", []string{"internal/agent/stdloop"}, "L0 核心不得导入 L1"},
		{"internal/modelgw/speech.go", []string{"internal/adapter", "internal/adapter/device"}, "L0 核心不得导入能力适配器"},
		{"internal/agent/stdloop/model.go", []string{"internal/modelgw", "internal/modelgw/sub"}, "L1 不得导入模型流网关实现"},
		{"internal/runtime/worker.go", []string{"internal/agent/stdloop", "sdk/go/orchestrator"}, "L0 核心不得导入 L1"},
		{"internal/application/config.go", []string{"internal/adapter", "internal/adapter/httpapi"}, "L0 核心不得导入能力适配器"},
		{"internal/policy/disclosure.go", []string{"internal/session", "internal/service", "internal/runtime", "internal/delegation",
			"internal/memory", "internal/agent", "internal/adapter"}, "L0 披露裁决不得依赖上层包"},
		{"internal/agent/loop.go", l1Storage, "L1 不得导入 L0 底层存储与裁决包"},
		{"sdk/go/orchestrator/replay/store.go", l1Storage, "L1 不得导入 L0 底层存储与裁决包"},
		{"internal/agent/stdloop/adapter.go", []string{"internal/adapter", "internal/adapter/device"}, "L1 不得导入能力适配器"},
		{"sdk/go/orchestrator/replay/adapter.go", []string{"internal/adapter/device"}, "L1 不得导入能力适配器"},
		{"internal/adapter/device/run.go", l1Imports, "能力适配器不得导入 L1"},
		{"sdk/nodesdk/run.go", l1Imports, "能力适配器不得导入 L1"},
		{"sdk/mobile/run.go", l1Imports, "能力适配器不得导入 L1"},
		{"internal/adapter/core.go", adapterStorage, "能力适配器不得导入 L0 存储与裁决包"},
		{"sdk/nodesdk/store.go", adapterStorage, "能力适配器不得导入 L0 存储与裁决包"},
		{"sdk/mobile/store.go", adapterStorage, "能力适配器不得导入 L0 存储与裁决包"},
		{"cmd/yanshi/eval.go", []string{"internal/eval", "internal/model/codex", "internal/decision/offline"}, "生产包不得导入离线评测或 Judge"},
		{"internal/commandconfig/indirect.go", []string{"internal/eval/report", "internal/model/codex/provider"}, "生产包不得导入离线评测或 Judge"},
		{"cmd/yanshi/serve.go", []string{"examples/l2"}, "生产包不得导入 L2 示例"},
		{"cmd/yanshi/roles/serve.go", []string{"examples/l2/golden_paths"}, "生产包不得导入 L2 示例"},
		{"internal/runtime/example.go", []string{"examples/l2/golden_paths"}, "生产包不得导入 L2 示例"},
		{"internal/agent/example.go", []string{"examples/l2/golden_paths"}, "生产包不得导入 L2 示例"},
		{"internal/adapter/example.go", []string{"examples/l2/golden_paths"}, "生产包不得导入 L2 示例"},
		{"sdk/go/orchestrator/example.go", []string{"examples/l2/golden_paths"}, "生产包不得导入 L2 示例"},
		{"sdk/nodesdk/example.go", []string{"examples/l2/golden_paths"}, "生产包不得导入 L2 示例"},
		{"sdk/other/example.go", []string{"examples/l2/golden_paths"}, "生产包不得导入 L2 示例"},
		{"internal/runtime/gen/sub.go", []string{"internal/agent"}, "L0 核心不得导入 L1"},
		{"internal/runtime/build/sub.go", []string{"internal/agent"}, "L0 核心不得导入 L1"},
		{"internal/runtime/bin/sub.go", []string{"internal/agent"}, "L0 核心不得导入 L1"},
	}
	cases = append(cases, importCase{"internal/agent/oneshot/service.go", []string{"internal/auth"}, "L1 单次调用不得构造入口身份"})
	for _, dir := range []string{"service", "runtime", "call", "capability", "delegation", "modelgw"} {
		cases = append(cases, importCase{
			"internal/" + dir + "/definitions.go",
			[]string{"internal/agentdef", "internal/release", "internal/oneshot", "internal/agent/agentdef", "internal/agent/release", "internal/agent/oneshot"},
			"L0 只经契约读取固定版本与准入上界",
		})
	}
	for _, dir := range []string{"app", "e2e", "sim", "eval", "deploytest"} {
		cases = append(cases, importCase{"internal/" + dir + "/roles/compose.go", []string{"examples/l2/golden_paths"}, "生产包不得导入 L2 示例"})
	}
	cases = append(cases,
		importCase{"internal/app/core_effects.go", []string{"internal/adapter/a2a"}, "装配核心不得静态导入具体能力适配器"},
		importCase{"api/jcs/jcs.go", []string{"internal/clock"}, "公开契约模块 api 不得导入仓库内其他包"},
		importCase{"sdk/go/orchestrator/workflow.go", []string{"internal/jcs"}, "公开 SDK 不得导入 internal 包"},
		importCase{"sdk/nodesdk/client.go", []string{"internal/effect"}, "公开 SDK 不得导入 internal 包"},
		importCase{"examples/deciders/demo/main.go", []string{"internal/service", "cmd/yanshi"}, "示例模块 examples 只能导入公开 api 与 sdk，不得导入内核内部包"},
		importCase{"internal/kernel/kernel.go", []string{"internal/agent/stdloop", "internal/adapter/a2a", "internal/app", "internal/webui", "internal/memory/pgmemory"}, "纯 L0 内核（internal/kernel、cmd/yanshi-kernel）不得导入业务/L1/适配器/控制台/向量记忆或示例包"},
		importCase{"cmd/yanshi-kernel/main.go", []string{"internal/agent/agentdef", "internal/webui", "internal/app"}, "纯 L0 内核（internal/kernel、cmd/yanshi-kernel）不得导入业务/L1/适配器/控制台/向量记忆或示例包"},
	)
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			root := t.TempDir()
			writeFixture(t, root, "go.mod", "// 测试模块\nmodule\t\""+fixtureModule+"\" // 模块路径\n")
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
	for path, imports := range map[string][]string{
		"internal/runtime/worker.go": {
			fixtureModule + "/internal/session",
			fixtureModule + "/internal/agentview",
			fixtureModule + "/internal/l10",
			fixtureModule + "/internal/adaptertools",
			fixtureModule + "/examples/l20",
			fixtureModule + "-other/internal/agent",
			"fmt",
		},
		"internal/agent/oneshot/service.go": {fixtureModule + "/internal/model/operation", fixtureModule + "/internal/oneshotapi"},
		"internal/agent/loop.go":            {fixtureModule + "/internal/model", fixtureModule + "/internal/pgtest"},
		"sdk/go/orchestrator/loop.go":       {fixtureModule + "/gen/yanshi/v1", fixtureModule + "/api/jcs"},
		"internal/adapter/device/bridge.go": {fixtureModule + "/internal/clock", fixtureModule + "/internal/effect"},
		"sdk/nodesdk/proof.go":              {fixtureModule + "/gen/yanshi/v1"},
		"sdk/mobile/proof.go":               {fixtureModule + "/sdk/nodesdk"},
		"cmd/yanshi/serve.go":               {fixtureModule + "/internal/app", fixtureModule + "/internal/agent", fixtureModule + "/internal/adapter/a2a"},
		"cmd/yanshi-tool/main.go":           {fixtureModule + "/examples/l2/golden_paths"},
		"examples/l2/golden_paths/main.go":  {fixtureModule + "/sdk/go/orchestrator"},
		"internal/app/roles/compose.go":     {fixtureModule + "/internal/agent"},
	} {
		writeImportFixture(t, root, path, imports...)
	}
	for _, dir := range []string{"e2e", "sim", "eval", "deploytest"} {
		writeImportFixture(t, root, "internal/"+dir+"/roles/compose.go", fixtureModule+"/internal/agent", fixtureModule+"/internal/adapter")
	}
	checkFixture(t, root, nil)
}

func TestIgnoredSources(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	const target = fixtureModule + "/examples/l2/golden_paths"
	writeImportFixture(t, root, "internal/app/compose_test.go", target)
	writeImportFixture(t, root, "cmd/yanshi/serve_test.go", target)
	// 根级跳过目录里的 Go 文件不属于受限来源，用无效源码验证目录被跳过。
	for _, dir := range []string{"gen", "build", "bin"} {
		writeFixture(t, root, dir+"/skipped.go", "package\n")
	}
	for _, dir := range []string{"node_modules", ".git", ".agents", ".claude", "testdata"} {
		writeFixture(t, root, dir+"/skipped.go", "package\n")
		writeImportFixture(t, root, "internal/runtime/"+dir+"/skipped.go", target)
	}
	checkFixture(t, root, nil)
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
	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestRemovedAgentPath(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, "go.mod", "module "+fixtureModule+"\n")
	writeImportFixture(t, root, "internal/app/wiring.go", fixtureModule+"/internal/l1/stdloop")
	writeImportFixture(t, root, "internal/app/wiring_test.go", fixtureModule+"/internal/l1")
	writeFixture(t, root, "internal/l1/empty.go", "package retired\n")
	got, err := checkImports(root)
	if err != nil || len(got) != 3 {
		t.Fatalf("目录、生产导入和测试导入应分别拒绝: %v, %v", got, err)
	}
	for _, v := range got {
		if !strings.Contains(v, "internal/l1") {
			t.Fatal(v)
		}
	}
}
