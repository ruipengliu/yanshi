package main

import (
	"bytes"
	"os"
	"os/exec"
	"strings"
	"testing"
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
