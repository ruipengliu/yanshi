package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
)

func TestInitCmdGeneratesValidRunnableWorkspace(t *testing.T) {
	dir := t.TempDir()
	if err := initCmd([]string{"-dir", dir, "-business-line", "acme", "-decider-url", "http://127.0.0.1:9123"}); err != nil {
		t.Fatalf("initCmd failed: %v", err)
	}
	// 默认拒绝覆盖已有文件（Fail-Closed）。
	if err := initCmd([]string{"-dir", dir}); err == nil {
		t.Fatal("expected initCmd without -force to refuse overwriting existing files")
	}

	// 生成的 yanshi.yaml、businesslines/ 与 targets/ 必须全部通过真实解析与校验。
	cfg, err := parseServeConfig([]string{"-config", filepath.Join(dir, "yanshi.yaml")})
	if err != nil {
		t.Fatalf("generated yanshi.yaml failed parseServeConfig: %v", err)
	}
	if cfg.storageKind != "memory" || cfg.addr != "127.0.0.1:8080" {
		t.Fatalf("unexpected cfg from generated yanshi.yaml: %+v", cfg)
	}
	lines, err := auth.LoadDir(filepath.Join(dir, "businesslines"))
	if err != nil || len(lines) != 1 || lines[0].Name != "acme" {
		t.Fatalf("generated businesslines failed auth.LoadDir: lines=%+v err=%v", lines, err)
	}
	reg, err := target.LoadDir(filepath.Join(dir, "targets"))
	if err != nil {
		t.Fatalf("generated targets failed target.LoadDir: %v", err)
	}
	if _, err := reg.Resolve("acme", "starter", "v1"); err != nil {
		t.Fatalf("generated target not resolvable: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "README.md")); err != nil {
		t.Fatalf("missing generated README.md: %v", err)
	}
	// -force 允许显式覆盖。
	if err := initCmd([]string{"-dir", dir, "-force"}); err != nil {
		t.Fatalf("initCmd -force failed: %v", err)
	}
}
