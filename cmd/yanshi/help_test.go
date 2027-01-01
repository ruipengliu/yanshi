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
		{"serve -h", "-config", false},
		{"doctor -h", "-config", false},
		{"migrate -h", "-config", false},
		{"outbox rotate-epoch -h", "-config", false},
		{"token -h", "-key", false},
		{"serve -unknown=" + marker, "-config", true},
		{"doctor -unknown=" + marker, "-config", true},
		{"doctor -config=/" + marker, "yanshi:", true},
		{"serve -roles=" + marker, "yanshi:", true},
		{"serve -profile=" + marker, "yanshi:", true},
		{"token", "yanshi:", true},
		{"outbox " + marker, "yanshi:", true},
		{"serve -config=/" + marker, "yanshi:", true},
		{"conformance -h", "-decider-url", false},
		{"inspect -h", "-session", false},
		{"inspect -unknown=" + marker, "-session", true},
		{"explain -h", "-proposal", false},
		{"explain -unknown=" + marker, "-proposal", true},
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
			for _, k := range []string{"TOKEN", "KEY", "PG_DSN", "PG_LISTEN_DSN", "ADAPTER_TOKEN", "POLICY_TOKEN"} {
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
