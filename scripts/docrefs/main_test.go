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
	writeFixture(t, "persona/go.mod", "module persona\n\ngo 1.27.1\n")
	writeFixture(t, "persona/knowledge/entity.go", "package knowledge\ntype Entity struct { Name string }\n")
	writeFixture(t, "apps/xinli/go.mod", "module xinli\n\ngo 1.27.1\n")
	writeFixture(t, "apps/xinli/doc.go", "package xinli\n")
	ix, err := buildIndex(".")
	if err != nil {
		t.Fatal(err)
	}
	if len(ix.pkgs) != 2 || ix.pkgs["knowledge"] == nil || ix.pkgs["xinli"] == nil {
		t.Fatalf("应按源码包名登记嵌套模块: %v", ix.pkgs)
	}
	for _, ref := range []string{"knowledge.Entity", "persona/knowledge.Entity.Name", "persona/knowledge/", "apps/xinli/doc.go:1"} {
		if msg := ix.checkSpan(ref); msg != "" {
			t.Errorf("有效引用 %q: %s", ref, msg)
		}
	}
	for _, ref := range []string{"knowledge.Missing", "persona/knowledge.Entity.Missing", "persona/missing.go", "apps/xinli/missing.go"} {
		if msg := ix.checkSpan(ref); msg == "" {
			t.Errorf("未报告失效引用 %q", ref)
		}
	}
}

func TestLayerGlossaries(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, path := range []string{"CONTEXT.md", "persona/CONTEXT.md", "apps/xinli/CONTEXT.md", "docs/design/persona-architecture.md", "docs/review/history.md"} {
		writeFixture(t, path, "# 术语\n")
	}
	files, err := docFiles()
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"persona/CONTEXT.md", "apps/xinli/CONTEXT.md"} {
		if !slices.Contains(files, path) {
			t.Errorf("未扫描术语表 %s", path)
		}
	}
	if slices.Contains(files, "docs/review/history.md") {
		t.Error("历史评审不应纳入检查")
	}
	for _, link := range []struct{ file, target string }{
		{"persona/CONTEXT.md", "../CONTEXT.md"},
		{"persona/CONTEXT.md", "../docs/design/persona-architecture.md"},
		{"apps/xinli/CONTEXT.md", "../../CONTEXT.md"},
		{"apps/xinli/CONTEXT.md", "../../persona/CONTEXT.md"},
	} {
		if msg := checkLink(link.file, link.target); msg != "" {
			t.Errorf("%s: %s", link.file, msg)
		}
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
	if !historical("docs/adr/0050-x.md") || historical("docs/design/m7.md") {
		t.Error("ADR 正文是历史记录，设计文档不是")
	}
}

func TestSkipResultsDirs(t *testing.T) {
	t.Chdir(t.TempDir())
	writeFixture(t, "eval-results/snap/old.go", "// ADR-"+"0037\npackage snap\ntype Stale struct{}\n")
	writeFixture(t, "bench-results/run/bench.go", "// ADR-"+"0010\npackage run\n")
	writeFixture(t, "internal/ok/ok.go", "package ok\ntype Live struct{}\n")

	ix, err := buildIndex(".")
	if err != nil {
		t.Fatal(err)
	}
	if ix.pkgs["snap"] != nil || ix.pkgs["ok"] == nil {
		t.Fatalf("buildIndex 应跳过 eval-results 但索引正常源码: %v", ix.pkgs)
	}

	var seen []string
	if err := sourceComments(".", func(path string, _ int, _ string) {
		seen = append(seen, filepath.ToSlash(path))
	}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 0 {
		t.Fatalf("sourceComments 不应扫描 eval-results/bench-results: %v", seen)
	}
}
