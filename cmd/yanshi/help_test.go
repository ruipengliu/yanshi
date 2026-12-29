package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

// 使用真实的命令入口，包括解析时的帮助和退出。子进程只接收合成配置，失败时不回显正文。
func TestHelpOmitsEnvironmentValues(t *testing.T) {
	const marker = "private-config-fixture"
	for _, tc := range []struct {
		args, flag string
		invalid    bool
	}{
		{"serve -h", "-config", false},
		{"migrate -h", "-config", false},
		{"outbox rotate-epoch -h", "-config", false},
		{"chat -h", "-token", false},
		{"node -h", "-token", false},
		{"bench -h", "-key", false},
		{"token -h", "-key", false},
		{"chat -unknown-flag", "-token", true},
		{"serve -unknown=" + marker, "-config", true},
		{"serve -roles=" + marker, "yanshi:", true},
		{"serve -profile=" + marker, "yanshi:", true},
		{"chat --" + marker, "-token", true},
		{"token", "yanshi:", true},
		{"node", "yanshi:", true},
		{"bench -duration=3s", "yanshi:", true},
		{"outbox " + marker, "yanshi:", true},
		{"serve -config=/" + marker, "yanshi:", true},
		{"conformance -h", "-decider-url", false},
	} {
		if child := os.Getenv("YANSHI_HELP_FIXTURE"); child != "" {
			if child != tc.args {
				continue
			}
			os.Args = append([]string{"yanshi"}, strings.Fields(tc.args)...)
			main()
			return
		}
		t.Run(strings.ReplaceAll(tc.args, marker, "redacted"), func(t *testing.T) {
			t.Parallel()
			c := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHelpOmitsEnvironmentValues$")
			c.Env = []string{"YANSHI_HELP_FIXTURE=" + tc.args, "HOME=/tmp/" + marker}
			for _, k := range []string{"TOKEN", "KEY", "PG_DSN", "PG_LISTEN_DSN", "SHARDS", "ADAPTER_URL", "SANDBOX_HTTP_URL", "S3_ENDPOINT", "PUSH_WEBHOOK_URL"} {
				c.Env = append(c.Env, "YANSHI_"+k+"="+marker)
			}
			out, err := c.CombinedOutput()
			if (err != nil) != tc.invalid || !bytes.Contains(out, []byte(tc.flag)) {
				t.Fatalf("expected usage including %s, error=%v, out=%q", tc.flag, err, string(out))
			}
			if bytes.Contains(out, []byte(marker)) {
				t.Fatal("CLI diagnostics included a private value")
			}
		})
	}
}

func TestNodeConnectionErrorsOmitArguments(t *testing.T) {
	const marker = "private-node-fixture"
	for name, args := range map[string][]string{
		"address": {"-server", "ws://example.invalid/%" + marker},
		"syntax":  {"-mcp", marker},
		"command": {"-mcp", "test=/nonexistent/" + marker},
		"root":    {"-root", "/nonexistent/" + marker},
	} {
		t.Run(name, func(t *testing.T) {
			err := nodeCmd(append([]string{"-key=", "-token=", "-state", t.TempDir()}, args...))
			if err == nil || strings.Contains(err.Error(), marker) {
				t.Fatal("unsafe or missing node diagnostic")
			}
		})
	}
}

func TestChatUploadOmitsPrivatePath(t *testing.T) {
	const marker = "private-upload-fixture"
	root := filepath.Join(t.TempDir(), marker)
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	c := &chatSession{gateway: &kernel.Client{}}
	for _, path := range []string{root, filepath.Join(root, "missing")} {
		if err := c.command(t.Context(), "/upload "+path); err == nil || strings.Contains(err.Error(), marker) || errors.Is(err, kernel.ErrInvalidRequest) {
			t.Error("upload exposed the private path or attempted to submit an invalid file")
		}
	}
}
