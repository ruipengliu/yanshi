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
		{"serve -h", "-pg-dsn", false},
		{"migrate -h", "-pg-dsn", false},
		{"outbox rotate-epoch -h", "-pg-dsn", false},
		{"chat -h", "-token", false},
		{"node -h", "-token", false},
		{"bench -h", "-key", false},
		{"token -h", "-key", false},
		{"chat -unknown-flag", "-token", true},
		{"serve -workers=" + marker, "-workers", true},
		{"serve -roles=" + marker, "-roles", true},
		{"serve -blob=" + marker, "-blob", true},
		{"serve -worker-pool=" + marker + " -shards=", "-worker-pool", true},
		{"serve -sandbox=" + marker, "sandbox", true},
		{"serve -log-format=" + marker + " -shards=", "-log-format", true},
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
				t.Fatalf("expected usage including %s, error=%v", tc.flag, err)
			}
			if bytes.Contains(out, []byte(marker)) {
				t.Fatal("CLI diagnostics included a private value")
			}
		})
	}
}

func TestPrivateFlagValidation(t *testing.T) {
	const marker = "private-endpoint-fixture"
	_, endpointErr := parseAdapterEndpoints("adapter=https://user:" + marker + "@example.invalid")
	_, relayErr := parseAllowRelay(marker)
	for name, err := range map[string]error{"adapter-endpoints": endpointErr, "allow-relay": relayErr} {
		if err == nil || !strings.Contains(err.Error(), name) || strings.Contains(err.Error(), marker) {
			t.Errorf("missing or unsafe diagnostic for %s", name)
		}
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

func TestServeOmitsConfigPaths(t *testing.T) {
	const marker = "private-serve-fixture"
	t.Setenv("YANSHI_SHARDS", "")
	t.Setenv("YANSHI_SESSION_KEY_SECRET", strings.Repeat("s", 32))
	t.Setenv("YANSHI_OUTBOX_V2_KEYS", "")
	d := t.TempDir()
	path := filepath.Join(d, marker)
	for _, flag := range []string{"-providers", "-targets", "-businesslines", "-kernel-approval-keys", "-kernel-step-keys", "-kernel-execution-keys", "-outbox-v2-keys", "-session-key-secret-file", "-moderation-terms", "-auth", "-storage", "-moderation"} {
		t.Run(flag, func(t *testing.T) {
			args := []string{"-roles=gateway", "-targets=" + d, "-storage=invalid", "-moderation=mock"}
			if flag == "-businesslines" {
				args = append(args, "-auth=jwt")
			}
			if flag == "-auth" || flag == "-storage" || flag == "-moderation" {
				args = append(args, flag+"="+marker)
			} else {
				args = append(args, flag+"="+path)
			}
			if err := serve(args); err == nil || strings.Contains(err.Error(), marker) || !strings.Contains(err.Error(), strings.TrimPrefix(flag, "-")) {
				t.Error("unsafe or imprecise serve diagnostic")
			}
		})
	}
}

func TestServeOmitsLimitAndPricingValues(t *testing.T) {
	const marker = "private-serve-fixture"
	t.Setenv("YANSHI_SHARDS", "")
	t.Setenv("YANSHI_SESSION_KEY_SECRET", strings.Repeat("s", 32))
	t.Setenv("YANSHI_OUTBOX_V2_KEYS", "")
	d := t.TempDir()
	privateDir := filepath.Join(d, marker)
	if err := os.Mkdir(privateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	badPrice := filepath.Join(d, "prices.yaml")
	writeProviderTestConfig(t, badPrice, "models:\n  provider/model: {input: "+marker+"}\n")
	for _, tc := range []struct{ name, flag, value string }{
		{"spec", "model-limit", marker},
		{"provider", "model-limit", marker + ":rps=1"},
		{"key", "model-limit", "openai:" + marker + "=1"},
		{"number", "model-limit", "openai:rps=" + marker},
		{"directory", "pricing", privateDir},
		{"price", "pricing", badPrice},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"-roles=gateway", "-targets=" + t.TempDir(), "-storage=invalid", "-moderation=mock", "-" + tc.flag + "=" + tc.value}
			if err := serve(args); err == nil || strings.Contains(err.Error(), marker) || !strings.Contains(err.Error(), "-"+tc.flag) {
				t.Error("unsafe or imprecise serve diagnostic")
			}
		})
	}
}
