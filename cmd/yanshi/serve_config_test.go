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
		{"negative user limit", "-admission-max-active-per-user", []string{"-admission-max-active-per-user=-1"}},
		{"negative capacity", "-admission-max-ready", []string{"-admission-max-ready=-1"}},
		{"negative wait", "-admission-max-wait", []string{"-admission-max-wait=-1s"}},
		{"negative resume", "-admission-resume-wait", []string{"-admission-resume-wait=-1s"}},
		{"resume only", "-admission-resume-wait", []string{"-admission-resume-wait=2s"}},
		{"no hysteresis", "-admission-resume-wait", []string{"-admission-max-wait=1s", "-admission-resume-wait=1s"}},
		{"negative", "-workers", []string{"-workers=-1"}},
		{"sandbox", "unknown sandbox", []string{"-sandbox=typo"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"-targets=" + t.TempDir(), "-storage=invalid"}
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
		cfg, err := parseServeConfig([]string{"-roles=" + tc.role, "-workers=8", "-worker-pool=" + tc.pool, "-worker-business-lines= a , b"})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.workers != tc.workers || cfg.interactiveWorkers != tc.interactive || strings.Join(cfg.workerLines, ",") != "a,b" {
			t.Fatalf("角色 %s 池 %s 的参数错误，workers=%d interactive=%d", tc.role, tc.pool, cfg.workers, cfg.interactiveWorkers)
		}
		if cfg.pricing != "" || cfg.moderationKind != "none" {
			t.Fatalf("默认参数错误：pricing=%q moderation=%q", cfg.pricing, cfg.moderationKind)
		}
	}
}

func TestServeDoesNotOpenStorageForInvalidPolicy(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "")
	t.Setenv("YANSHI_SESSION_KEY_SECRET", "")
	d := t.TempDir()
	err := serve([]string{"-roles=gateway", "-targets=" + d, "-storage=invalid", "-moderation-url=", "-moderation=http"})
	if err == nil || !strings.Contains(err.Error(), "-moderation http requires") {
		t.Fatalf("存储打开前应拒绝无效审核配置，得到 %v", err)
	}
}
