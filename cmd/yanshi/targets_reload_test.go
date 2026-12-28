package main

import (
	"os"
	"path/filepath"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

func readReleaseReloadErrors(t *testing.T) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.ReleaseReloadErrors.WithLabelValues().Write(&m); err != nil {
		t.Fatalf("read ReleaseReloadErrors: %v", err)
	}
	return m.GetCounter().GetValue()
}

func TestReloadServeTargetsFailClosedAndAtomicSwap(t *testing.T) {
	dir := t.TempDir()
	defPath := filepath.Join(dir, "agent.yaml")
	writeDef := func(content string) {
		t.Helper()
		if err := os.WriteFile(defPath, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeDef(`
business_line: acme
id: agent
version: v1
default: true
decider:
  url: https://example.com/v1
`)
	reg, err := loadServeTargets(dir, true)
	if err != nil {
		t.Fatalf("loadServeTargets v1: %v", err)
	}
	cfg := &serveConfig{
		targetsDirs:     dir,
		targetsExplicit: true,
		authMode:        "none",
		roles:           map[string]bool{"gateway": true},
	}
	setup := &runtimeSetup{targets: reg}

	// 非法 YAML 必须保留原快照并递增 ReleaseReloadErrors。
	before := readReleaseReloadErrors(t)
	writeDef(`not: [valid`)
	if err := reloadServeTargets(cfg, setup, nil); err == nil {
		t.Fatal("expected reload error for malformed YAML")
	}
	if after := readReleaseReloadErrors(t); after != before+1 {
		t.Fatalf("ReleaseReloadErrors = %v, want %v", after, before+1)
	}
	if got, err := setup.targets.DefaultVersion("acme", "agent"); err != nil || got != "v1" {
		t.Fatalf("DefaultVersion after failed reload = (%q, %v), want (v1, nil)", got, err)
	}

	// 生产模式下缺少对应业务线签名密钥时必须拒绝热加载。
	writeDef(`
business_line: acme
id: agent
version: v2
default: true
decider:
  url: https://example.com/v2
`)
	prodCfg := *cfg
	prodCfg.production = true
	if err := reloadServeTargets(&prodCfg, setup, nil); err == nil {
		t.Fatal("expected reload error in production mode without signing keys")
	}
	if after := readReleaseReloadErrors(t); after != before+2 {
		t.Fatalf("ReleaseReloadErrors = %v, want %v", after, before+2)
	}
	if got, err := setup.targets.DefaultVersion("acme", "agent"); err != nil || got != "v1" {
		t.Fatalf("DefaultVersion after rejected prod reload = (%q, %v), want (v1, nil)", got, err)
	}

	// 合法更新原子切换默认版本，同时保留 v1 为退役版本。
	if err := reloadServeTargets(cfg, setup, nil); err != nil {
		t.Fatalf("reloadServeTargets v2: %v", err)
	}
	if got, err := setup.targets.DefaultVersion("acme", "agent"); err != nil || got != "v2" {
		t.Fatalf("DefaultVersion after v2 reload = (%q, %v), want (v2, nil)", got, err)
	}
	old, err := setup.targets.Resolve("acme", "agent", "v1")
	if err != nil || !old.Retired {
		t.Fatalf("expected v1 preserved as retired, got (%+v, %v)", old, err)
	}
}
