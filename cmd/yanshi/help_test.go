package main

import (
	"bytes"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// flag.ExitOnError 在打印帮助后会退出进程。子进程只接收合成配置，失败时不回显帮助正文。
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
	} {
		if child := os.Getenv("YANSHI_HELP_FIXTURE"); child != "" {
			if child != tc.args {
				continue
			}
			os.Args = append([]string{"yanshi"}, strings.Fields(tc.args)...)
			main()
			return
		}
		t.Run(tc.args, func(t *testing.T) {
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
				t.Fatal("usage included an inherited setting")
			}
		})
	}
}
