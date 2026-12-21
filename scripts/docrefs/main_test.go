package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func writeFixture(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestNestedModules(t *testing.T) {
	t.Chdir(t.TempDir())
	writeFixture(t, "go.mod", "module yanshi\n\ngo 1.27.1\n")
	writeFixture(t, "sdk/fixture/go.mod", "module example.com/fixture\n\ngo 1.27.1\n")
	writeFixture(t, "sdk/fixture/knowledge/entity.go", "package knowledge\ntype Entity struct { Name string }\n")
	writeFixture(t, "scripts/example/go.mod", "module example.com/tools\n\ngo 1.27.1\n")
	writeFixture(t, "scripts/example/doc.go", "package tools\n")
	ix, err := buildIndex(".")
	if err != nil {
		t.Fatal(err)
	}
	if len(ix.pkgs) != 2 || ix.pkgs["knowledge"] == nil || ix.pkgs["tools"] == nil {
		t.Fatalf("应按源码包名登记嵌套模块: %v", ix.pkgs)
	}
	for _, ref := range []string{"knowledge.Entity", "sdk/fixture/knowledge.Entity.Name", "sdk/fixture/knowledge/", "scripts/example/doc.go:1"} {
		if msg := ix.checkSpan(ref); msg != "" {
			t.Errorf("有效引用 %q: %s", ref, msg)
		}
	}
	for _, ref := range []string{"knowledge.Missing", "sdk/fixture/knowledge.Entity.Missing", "sdk/fixture/missing.go", "scripts/example/missing.go"} {
		if msg := ix.checkSpan(ref); msg == "" {
			t.Errorf("未报告失效引用 %q", ref)
		}
	}
}

func TestKernelDocs(t *testing.T) {
	t.Chdir(t.TempDir())
	want := []string{
		".agents/skills/dispatch/SKILL.md",
		"AGENTS.md", "CLAUDE.md", "CODING_STANDARDS.md", "GLOSSARY.md", "README.md",
		"deploy/failover/README.md",
		"docs/agents/domain.md", "docs/operations/deployment.md", "docs/proposals/example.md",
		"sdk/python/README.md",
		"testdata/stream-sdk/README.md",
	}
	for _, path := range want {
		writeFixture(t, path, "# 文档\n")
	}
	files, err := docFiles()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(files, want) {
		t.Fatalf("扫描文件 = %v，预期 %v", files, want)
	}
	if msg := checkLink("docs/operations/deployment.md", "../../GLOSSARY.md"); msg != "" {
		t.Fatal(msg)
	}
	// 缺少可选文档目录时应静默跳过。
	t.Chdir(t.TempDir())
	base := []string{"AGENTS.md", "CLAUDE.md", "CODING_STANDARDS.md", "GLOSSARY.md", "README.md"}
	for _, path := range base {
		writeFixture(t, path, "# 文档\n")
	}
	files, err = docFiles()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(files, base) {
		t.Fatalf("缺少可选目录时扫描文件 = %v，预期 %v", files, base)
	}
}

func TestSupersededADRs(t *testing.T) {
	t.Chdir(t.TempDir())
	writeFixture(t, adrIndex, `# ADR 索引

## 内核 ADR

| ADR | 标题 | 状态 | 取代关系 |
|---|---|---|---|
| [0052](0052-x.md) | 现行 | accepted | 整合并取代 0036、0050 |

## 已取代、迁出或不实施的内核 ADR

| ADR | 标题 | 状态 | 取代关系 |
|---|---|---|---|
| [0040](0040-x.md) | 触发 | 被取代 | 被 0045、0050（现 0052）取代 |
| [0050](0050-x.md) | 原文 | 被取代 | 被 0052 整合并取代 |
| [0057](0057-x.md) | 迁移 | 不实施 | 被 0051 的 2026-11-15 修订取代 |

## 业务层 ADR
`)
	succ, err := supersededADRs(adrIndex)
	if err != nil {
		t.Fatal(err)
	}
	if len(succ) != 3 || !slices.Equal(succ["0040"], []string{"0045", "0052"}) || !slices.Equal(succ["0057"], []string{"0051"}) {
		t.Fatalf("取代关系解析有误: %v", succ)
	}
	for _, line := range []string{"见 ADR-0052", "ADR-0050（现 ADR-0052）", "ADR-0050 已整合进 0052", "ADR-0040 的保证迁入 ADR-0045"} {
		if msgs := checkADRRefs(succ, line); len(msgs) != 0 {
			t.Errorf("%q 不应报告: %v", line, msgs)
		}
	}
	for _, line := range []string{"按 ADR-0050 删除", "ADR-0040 与 ADR-0050", "ADR-0057 见 10052"} {
		if msgs := checkADRRefs(succ, line); len(msgs) == 0 {
			t.Errorf("%q 应报告引用了已取代的 ADR", line)
		}
	}
	if !historical("docs/adr/0050-x.md") || historical("docs/proposals/example.md") || historical("docs/guides/api.md") {
		t.Error("ADR 正文允许历史编号，提案与指南须检查现行 ADR")
	}
}

func TestSkipResultsDirs(t *testing.T) {
	t.Chdir(t.TempDir())
	writeFixture(t, "eval-results/snap/old.go", "// ADR-"+"0037\npackage snap\ntype Stale struct{}\n")
	writeFixture(t, "bench-results/run/bench.go", "// ADR-"+"0010\npackage run\n")
	writeFixture(t, ".agents/worktrees/card1/old.go", "// ADR-"+"0037\npackage wt\ntype Worktree struct{}\n")
	writeFixture(t, "sdk/python/.venv/pkg/README.md", "# venv doc\n")
	writeFixture(t, "sdk/python/README.md", "# sdk doc\n")
	writeFixture(t, "internal/ok/ok.go", "package ok\ntype Live struct{}\n")

	ix, err := buildIndex(".")
	if err != nil {
		t.Fatal(err)
	}
	if ix.pkgs["snap"] != nil || ix.pkgs["wt"] != nil || ix.pkgs["ok"] == nil {
		t.Fatalf("buildIndex 应跳过 eval-results/worktrees 但索引正常源码: %v", ix.pkgs)
	}

	var seen []string
	if err := sourceComments(".", func(path string, _ int, _ string) {
		seen = append(seen, filepath.ToSlash(path))
	}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 0 {
		t.Fatalf("sourceComments 不应扫描 eval-results/bench-results/worktrees: %v", seen)
	}

	files, err := docFiles()
	if err != nil {
		t.Fatal(err)
	}
	wantDocs := []string{"AGENTS.md", "CLAUDE.md", "CODING_STANDARDS.md", "GLOSSARY.md", "README.md", "sdk/python/README.md"}
	if !slices.Equal(files, wantDocs) {
		t.Fatalf("docFiles 应跳过 .venv 但保留正常文档: got %v, want %v", files, wantDocs)
	}
}
