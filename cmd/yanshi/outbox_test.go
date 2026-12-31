package main

import (
	"bytes"
	"context"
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
			for _, want := range []string{"init", "serve", "outbox", "migrate", "keygen", "token", "conformance"} {
				if !strings.Contains(got, want) {
					t.Fatalf("help output missing %q: %s", want, got)
				}
			}
		})
	}
}

func TestOutboxSubcommandCLIValidation(t *testing.T) {
	app := newApp()
	var stdout, stderr bytes.Buffer
	app.SetOutput(&stdout, &stderr)
	if err := app.Outbox(context.Background(), []string{"-h"}); err != nil {
		t.Fatalf("outbox -h failed: %v", err)
	}
	if err := app.Outbox(context.Background(), []string{"rotate-epoch", "-h"}); err != nil {
		t.Fatalf("outbox rotate-epoch -h failed: %v", err)
	}
	if err := app.Outbox(context.Background(), []string{"rotate-epoch"}); err == nil || !strings.Contains(err.Error(), "-yes") {
		t.Fatalf("expected -yes requirement, got %v", err)
	}
	if err := app.Outbox(context.Background(), []string{"unknown"}); err == nil || !strings.Contains(err.Error(), "unknown outbox subcommand") {
		t.Fatalf("expected unknown subcommand error, got %v", err)
	}
}
