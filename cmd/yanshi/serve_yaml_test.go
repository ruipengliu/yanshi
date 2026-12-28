package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServeYAMLConfigAndCLIOverride(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "yanshi.yaml")
	content := `
addr: "127.0.0.1:9090"
roles: [gateway, worker]
workers:
  count: 8
  pool: any
gateway:
  user_rps: 12.5
  max_user_streams: 4
admission:
  cluster_max_ready: 100
models:
  breaker_threshold: 5
  breaker_cooldown: 15s
  model_limits:
    - "openai:concurrency=10,breaker-threshold=3"
security:
  allow_relay:
    - "bl1=dest1"
    - "bl2=*"
`
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	// CLI -workers=12 必须覆盖 YAML 中的 8。
	cfg, err := parseServeConfig([]string{"-config", cfgPath, "-workers", "12"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.addr != "127.0.0.1:9090" || cfg.workers != 12 || cfg.workerPool != "any" {
		t.Fatalf("unexpected cfg: addr=%s workers=%d pool=%s", cfg.addr, cfg.workers, cfg.workerPool)
	}
	if cfg.gatewayUserRPS != 12.5 || cfg.gatewayMaxUserStreams != 4 || cfg.admissionClusterMaxReady != 100 {
		t.Fatalf("unexpected limits: rps=%v streams=%d cluster=%d", cfg.gatewayUserRPS, cfg.gatewayMaxUserStreams, cfg.admissionClusterMaxReady)
	}
	if cfg.modelLimits.BreakerThreshold != 5 || cfg.modelLimits.BreakerCooldown != 15*time.Second {
		t.Fatalf("unexpected breaker limits: %+v", cfg.modelLimits)
	}
	if len(cfg.modelLimitSpecs) != 1 || cfg.allowRelay != "bl1=dest1,bl2=*" {
		t.Fatalf("unexpected slices: specs=%v relay=%q", cfg.modelLimitSpecs, cfg.allowRelay)
	}
}

func TestServeYAMLRejectsUnknownField(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(cfgPath, []byte("addr: 127.0.0.1:8080\nunknown_option: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := parseServeConfig([]string{"-config", cfgPath})
	if err == nil {
		t.Fatal("expected fail-closed error for unknown YAML field")
	}
	msg := err.Error()
	if !strings.Contains(msg, "line 2") || !strings.Contains(msg, "unknown_option") || strings.Contains(msg, "bad.yaml") {
		t.Fatalf("expected structured line/field error without path echo, got: %s", msg)
	}
}

func TestServeYAMLTypeMismatchRedactsSecretAndExpandsEnv(t *testing.T) {
	dir := t.TempDir()
	badType := filepath.Join(dir, "type.yaml")
	secretVal := "super-secret-value-999"
	if err := os.WriteFile(badType, []byte("workers:\n  count: "+secretVal+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := parseServeConfig([]string{"-config", badType})
	if err == nil {
		t.Fatal("expected type mismatch error")
	}
	if strings.Contains(err.Error(), secretVal) || strings.Contains(err.Error(), "type.yaml") {
		t.Fatalf("error leaked raw YAML scalar value or path: %s", err.Error())
	}
	if !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("expected line diagnostic, got: %s", err.Error())
	}

	envCfg := filepath.Join(dir, "env.yaml")
	if err := os.WriteFile(envCfg, []byte("addr: \"${YANSHI_TEST_ADDR}\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := parseServeConfig([]string{"-config", envCfg}); err == nil || !strings.Contains(err.Error(), "YANSHI_TEST_ADDR") {
		t.Fatalf("expected fail-closed unset env error, got: %v", err)
	}
	t.Setenv("YANSHI_TEST_ADDR", "127.0.0.1:19090")
	cfg, err := parseServeConfig([]string{"-config", envCfg})
	if err != nil {
		t.Fatalf("expected env expansion to succeed: %v", err)
	}
	if cfg.addr != "127.0.0.1:19090" {
		t.Fatalf("addr = %q, want 127.0.0.1:19090", cfg.addr)
	}
}

func TestParseAllowRelay(t *testing.T) {
	fn, err := parseAllowRelay("bl1=dest1,bl2=*")
	if err != nil {
		t.Fatal(err)
	}
	check := func(bl, dest string, want bool) {
		t.Helper()
		got, err := fn(t.Context(), bl, dest)
		if err != nil || got != want {
			t.Fatalf("allowRelay(%q, %q) = (%v, %v), want (%v, nil)", bl, dest, got, err, want)
		}
	}
	check("bl1", "dest1", true)
	check("bl1", "dest2", false)
	check("bl2", "anything", true)
	check("bl3", "dest1", false)
	if _, err := parseAllowRelay("invalid-entry"); err == nil {
		t.Fatal("expected invalid allow-relay entry error")
	}
}
