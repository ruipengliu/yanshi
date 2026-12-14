package main

import (
	"strings"
	"testing"
)

func TestServeChecksOptionsBeforeLoadingDefinitions(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "")
	t.Setenv("YANSHI_SESSION_KEY_SECRET", "")
	for _, tc := range []struct {
		name, want string
		args       []string
	}{
		{"positionals", "unexpected argument", []string{"mistake", "-faults"}},
		{"mixed", "-interactive-workers", []string{"-workers=3", "-interactive-workers=3"}},
		{"pool", "-worker-pool", []string{"-worker-pool=unknown"}},
		{"negative", "-workers", []string{"-workers=-1"}},
		{"sandbox", "unknown sandbox", []string{"-sandbox=typo"}},
		{"read", "percentage", []string{"-entry-a-unified-read=example=101"}},
		{"text", "percentage", []string{"-entry-a-unified-text=example=-2"}},
		{"rollout", "percentage", []string{"-entry-a-rollout=example=x"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"-agents=" + invalidModelAgentsDir(t), "-storage=invalid"}
			if err := serve(append(args, tc.args...)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("应先拒绝参数 %v，得到 %v", tc.args, err)
			}
		})
	}
}

func TestServeConfigKeepsRoleDefaults(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "")
	for _, tc := range []struct {
		role, pool           string
		workers, interactive int
	}{
		{"all", "mixed", 8, 2}, {"worker", "interactive", 8, 8}, {"worker", "any", 8, 0}, {"gateway", "mixed", 0, 0},
	} {
		cfg, err := parseServeConfig([]string{"-roles=" + tc.role, "-workers=8", "-worker-pool=" + tc.pool, "-worker-business-lines= a , b", "-entry-a-rollout=a=10", "-entry-a-unified-text=b=20", "-entry-a-unified-read=c=30"})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.workers != tc.workers || cfg.interactiveWorkers != tc.interactive || strings.Join(cfg.workerLines, ",") != "a,b" ||
			cfg.entryARollout["a"] != 10 || cfg.textRollout["b"] != 20 || cfg.readRollout["c"] != 30 {
			t.Fatalf("角色 %s 池 %s 的参数错误，workers=%d interactive=%d", tc.role, tc.pool, cfg.workers, cfg.interactiveWorkers)
		}
	}
}

func TestServeDoesNotOpenStorageForInvalidPolicy(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "")
	t.Setenv("YANSHI_SESSION_KEY_SECRET", "")
	d := t.TempDir()
	for _, tc := range []struct{ flag, want string }{
		{"-moderation=http", "-moderation http requires"},
		{"-injection-check=unavailable", "-injection-check"},
	} {
		err := serve([]string{"-roles=gateway", "-agents=" + d, "-oneshots=" + d, "-storage=invalid", "-moderation-url=", tc.flag})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("存储打开前应拒绝 %s，得到 %v", tc.flag, err)
		}
	}
}
