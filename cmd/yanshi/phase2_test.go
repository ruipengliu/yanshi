package main

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
)

func TestPhase2CloudNativeProductionOptions(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	m, err := moderatorFor("http", "https://m1.example/v1,https://m2.example/v1", "", time.Second, logger)
	if err != nil {
		t.Fatal(err)
	}
	failover, ok := m.(moderation.Failover)
	if !ok || len(failover.Providers) != 2 {
		t.Fatalf("expected 2-endpoint moderation failover, got %#v", m)
	}
	if _, err := moderatorFor("http,http", "https://m1.example/v1,https://m2.example/v1,https://m3.example/v1", "", time.Second, logger); err == nil {
		t.Fatal("expected error for mismatched moderation URL count")
	}

	dir := t.TempDir()
	base := []string{
		"-production",
		"-roles=gateway,worker",
		"-auth=jwt",
		"-storage=postgres",
		"-pg-dsn=postgres://app:pw@db.internal/yanshi?sslmode=require",
		"-migrate=false",
		"-blob=s3",
		"-s3-ssl=true",
		"-s3-iam-auth=true",
		"-moderation=none",
		"-allow-unmoderated-production=true",
		"-kernel-approval-keys=" + dir,
		"-kernel-execution-keys=" + dir,
	}
	t.Setenv("YANSHI_S3_ACCESS_KEY", "")
	t.Setenv("YANSHI_S3_SECRET_KEY", "")
	if _, err := parseServeConfig(base); err != nil {
		t.Fatalf("expected IAM + allow-unmoderated-production to pass: %v", err)
	}

	t.Setenv("YANSHI_S3_ACCESS_KEY", "only-ak")
	if _, err := parseServeConfig(base); err == nil || !strings.Contains(err.Error(), "partial static") {
		t.Fatalf("expected partial static S3 credential error, got %v", err)
	}
	t.Setenv("YANSHI_S3_ACCESS_KEY", "")

	noOptIn := append([]string{}, base...)
	noOptIn[10] = "-allow-unmoderated-production=false"
	if _, err := parseServeConfig(noOptIn); err == nil || !strings.Contains(err.Error(), "moderation=http") {
		t.Fatalf("expected unmoderated production rejection without opt-in, got %v", err)
	}

	multiMod := append([]string{}, base...)
	multiMod[9] = "-moderation=http"
	multiMod[10] = "-moderation-url=https://m1.example/v1,https://m2.example/v1"
	if _, err := parseServeConfig(multiMod); err != nil {
		t.Fatalf("expected multi-endpoint HTTPS moderation chain to pass: %v", err)
	}
	badMultiMod := append([]string{}, multiMod...)
	badMultiMod[10] = "-moderation-url=https://m1.example/v1,http://insecure.example/v1"
	if _, err := parseServeConfig(badMultiMod); err == nil || !strings.Contains(err.Error(), "HTTPS") {
		t.Fatalf("expected non-HTTPS failover endpoint rejection, got %v", err)
	}

	// 验证外部适配器 RequiresPrepare 目录装配（通过 -adapter-endpoints 自动绑定 Preparer）。
	catPath := filepath.Join(dir, "catalog.json")
	catJSON := `[{
		"adapter_id": "billing",
		"receiver_id": "billing:main",
		"business_line": "bl",
		"recipient": "svc",
		"resource": "inv",
		"policy_version": "p1",
		"risk": "high",
		"approval_mode": "always",
		"spec": {
			"capability_id": "charge",
			"capability_version": "1",
			"canonicalizer_version": "jcs",
			"idempotency_mode": "IDEMPOTENCY_MODE_KEYED_RETRY",
			"idempotency_window_seconds": 60,
			"reconcile_mode": "RECONCILE_MODE_POLL_BY_EFFECT_ID",
			"cancel_mode": "CANCEL_MODE_NONE",
			"requires_prepare": true
		}
	}]`
	if err := os.WriteFile(catPath, []byte(catJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &serveConfig{
		roles:            map[string]bool{"worker": true},
		adapterCatalog:   catPath,
		adapterEndpoints: "billing=https://billing.internal:8443",
	}
	opts := wiring.Options{}
	_, extRegs, extClients, err := cfg.configureAdapterCatalog(&opts)
	if err != nil {
		t.Fatalf("configureAdapterCatalog with RequiresPrepare failed: %v", err)
	}
	if len(extRegs) != 1 || extRegs[0].Preparer == nil || extClients["billing"] == nil {
		t.Fatalf("expected Preparer and client for billing adapter: regs=%+v clients=%v", extRegs, extClients)
	}
}
