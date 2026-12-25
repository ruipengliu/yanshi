package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIHelpExitsZeroOnStdout(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "yanshi")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build yanshi: %v\n%s", err, out)
	}
	for _, flag := range []string{"-h", "--help", "help"} {
		t.Run(flag, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			cmd := exec.Command(bin, flag)
			cmd.Stdout = &stdout
			cmd.Stderr = &stderr
			if err := cmd.Run(); err != nil {
				t.Fatalf("yanshi %s exited with error: %v (stderr=%q)", flag, err, stderr.String())
			}
			if stderr.Len() != 0 {
				t.Fatalf("expected empty stderr, got %q", stderr.String())
			}
			got := stdout.String()
			for _, want := range []string{"serve", "outbox", "migrate", "reshard", "chat", "conformance"} {
				if !strings.Contains(got, want) {
					t.Fatalf("help output missing %q: %s", want, got)
				}
			}
		})
	}
}

func TestOutboxRotateEpochValidation(t *testing.T) {
	var out bytes.Buffer
	if err := rotateOutboxEpoch(context.Background(), "", "postgres://invalid", false, &out); err == nil || !strings.Contains(err.Error(), "-yes") {
		t.Fatalf("expected -yes requirement, got %v", err)
	}
	if err := rotateOutboxEpoch(context.Background(), "", "", true, &out); err == nil || !strings.Contains(err.Error(), "-pg-dsn or -shards") {
		t.Fatalf("expected missing target error, got %v", err)
	}
	if err := rotateOutboxEpoch(context.Background(), "shards.json", "postgres://invalid", true, &out); err == nil || !strings.Contains(err.Error(), "not both") {
		t.Fatalf("expected mutual exclusivity error, got %v", err)
	}
	if err := outboxCmd([]string{"-h"}); err != nil {
		t.Fatalf("outbox -h failed: %v", err)
	}
	if err := outboxCmd([]string{"rotate-epoch", "-h"}); err != nil {
		t.Fatalf("outbox rotate-epoch -h failed: %v", err)
	}
	if err := outboxCmd([]string{"unknown"}); err == nil || !strings.Contains(err.Error(), "unknown outbox subcommand") {
		t.Fatalf("expected unknown subcommand error, got %v", err)
	}
	// 确认环境变量 YANSHI_TEST_PG 不存在时跳过真实数据库轮转测试。
	dsn := os.Getenv("YANSHI_TEST_PG")
	if dsn == "" {
		return
	}
}
