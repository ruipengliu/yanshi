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

func TestDocFilesAndLinks(t *testing.T) {
	t.Chdir(t.TempDir())
	want := []string{
		"AGENTS.md", "CONTRIBUTING.md", "README.md", "README.zh-CN.md", "SECURITY.md",
		"docs/vision.md",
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
	if msg := checkLink("docs/vision.md", "../README.md"); msg != "" {
		t.Fatal(msg)
	}
	if msg := checkLink("docs/vision.md", "../MISSING.md"); msg == "" {
		t.Fatal("未报告失效的相对链接")
	}
}

func TestSkipResultsDirs(t *testing.T) {
	t.Chdir(t.TempDir())
	writeFixture(t, "eval-results/snap/old.go", "package snap\ntype Stale struct{}\n")
	writeFixture(t, "bench-results/run/bench.go", "package run\n")
	writeFixture(t, "internal/ok/ok.go", "package ok\ntype Live struct{}\n")

	ix, err := buildIndex(".")
	if err != nil {
		t.Fatal(err)
	}
	if ix.pkgs["snap"] != nil || ix.pkgs["ok"] == nil {
		t.Fatalf("buildIndex 应跳过 eval-results 但索引正常源码: %v", ix.pkgs)
	}
}

func TestTLAHeaderRefsAndBraceExpansion(t *testing.T) {
	t.Chdir(t.TempDir())
	writeFixture(t, "spi/storage/tx.go", "package storage\ntype SessionTx interface{}\n")
	writeFixture(t, "internal/kernel/janitor/janitor.go", "package janitor\n")
	writeFixture(t, "internal/kernel/janitor/sweep.go", "package janitor\n")
	writeFixture(t, "docs/specs/Good.tla", "---- MODULE Good ----\n(*\n  对应实现：spi/storage.SessionTx、internal/kernel/janitor/{janitor,sweep}.go。\n*)\n")
	writeFixture(t, "docs/specs/Bad.tla", "---- MODULE Bad ----\n(*\n  对应实现：spi/storage.MissingType、internal/kernel/janitor/{janitor,missing}.go。\n*)\n")

	ix, err := buildIndex(".")
	if err != nil {
		t.Fatal(err)
	}
	files, err := tlaFiles()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(files, []string{"docs/specs/Bad.tla", "docs/specs/Good.tla"}) {
		t.Fatalf("tlaFiles = %v", files)
	}
	if issues, err := checkTLAHeader(ix, "docs/specs/Good.tla"); err != nil || len(issues) != 0 {
		t.Fatalf("Good.tla issues = (%v, %v), want none", issues, err)
	}
	if issues, err := checkTLAHeader(ix, "docs/specs/Bad.tla"); err != nil || len(issues) != 2 {
		t.Fatalf("Bad.tla issues = (%v, %v), want 2 issues", issues, err)
	}
}
