package server_test

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/server/builtins"
)

func TestSelfhostProfileProductionPreflight(t *testing.T) {
	reg := newTestRegistry()

	t.Setenv("YANSHI_PG_DSN", "postgres://yanshi@db.example.com:5432/yanshi?sslmode=require")
	t.Setenv("YANSHI_S3_ACCESS_KEY_ID", "test-access")
	t.Setenv("YANSHI_S3_SECRET_ACCESS_KEY", "test-secret")

	validYAML := []byte(`
version: 1
profile: selfhost
strategies:
  blob:
    provider: s3
    config:
      endpoint: "https://s3.us-east-1.amazonaws.com"
      region: "us-east-1"
      bucket: "yanshi-prod"
  kms:
    provider: pem-files
    config:
      step_dir: "keys/step"
      approval_dir: "keys/approval"
      execution_dir: "keys/execution"
  observability:
    tracing:
      provider: otlp-http
      config:
        endpoint: "https://otel.example.com/v1/traces"
`)
	cfg, err := server.LoadConfigBytes(validYAML, "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes failed: %v", err)
	}
	if cfg.Profile != builtins.SelfhostProfileName || !cfg.IsProduction() {
		t.Fatalf("unexpected resolved profile=%q prod=%v", cfg.Profile, cfg.IsProduction())
	}
	if cfg.Strategies.Storage.Provider != "postgres" || cfg.Strategies.LiveBus.Provider != "pg-live" {
		t.Fatalf("unexpected selfhost strategies: storage=%q livebus=%q", cfg.Strategies.Storage.Provider, cfg.Strategies.LiveBus.Provider)
	}
	caps, err := server.Preflight(cfg, reg)
	if err != nil {
		t.Fatalf("expected valid selfhost config to pass Preflight, got: %v", err)
	}
	if !caps.For(server.DomainBlob).Durable || !caps.For(server.DomainBlob).EncryptedTransit {
		t.Fatalf("expected s3 https blob capabilities durable+encrypted, got %+v", caps.For(server.DomainBlob))
	}

	// Fail-closed: HTTP S3 endpoint rejected in production
	httpS3YAML := bytes.ReplaceAll(validYAML, []byte("https://s3.us-east-1.amazonaws.com"), []byte("http://minio.local:9000"))
	cfgHTTP, err := server.LoadConfigBytes(httpS3YAML, "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes httpS3 failed: %v", err)
	}
	if _, err := server.Preflight(cfgHTTP, reg); err == nil || !strings.Contains(err.Error(), "https") {
		t.Fatalf("expected production http s3 to fail closed, got: %v", err)
	}

	// Fail-closed: HTTP OTLP endpoint rejected in production
	httpOTLPYAML := bytes.ReplaceAll(validYAML, []byte("https://otel.example.com/v1/traces"), []byte("http://otel.local:4318/v1/traces"))
	cfgOTLP, err := server.LoadConfigBytes(httpOTLPYAML, "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes httpOTLP failed: %v", err)
	}
	if _, err := server.Preflight(cfgOTLP, reg); err == nil || !strings.Contains(err.Error(), "https") {
		t.Fatalf("expected production http otlp-http to fail closed, got: %v", err)
	}

	// Fail-closed: missing PostgreSQL DSN rejected in production (no silent DevPGDSN fallback).
	t.Setenv("YANSHI_PG_DSN", "")
	if _, err := server.Preflight(cfg, reg); err == nil || !strings.Contains(err.Error(), "YANSHI_PG_DSN") {
		t.Fatalf("expected production postgres without DSN to fail closed, got: %v", err)
	}
}

func TestInitSelfhostGeneratesValidPreflightConfig(t *testing.T) {
	reg := newTestRegistry()
	var out, errOut bytes.Buffer
	app := server.NewApp(reg)
	app.SetOutput(&out, &errOut)

	dir := t.TempDir()
	if err := app.Init([]string{"-dir", dir, "-profile", "selfhost", "-business-line", "acme"}); err != nil {
		t.Fatalf("Init selfhost failed: %v", err)
	}

	t.Setenv("YANSHI_PG_DSN", builtins.DevPGDSN)
	t.Setenv("YANSHI_PG_LISTEN_DSN", builtins.DevPGDSN)
	t.Setenv("YANSHI_S3_ENDPOINT", "https://s3.example.com")
	t.Setenv("YANSHI_S3_REGION", "us-east-1")
	t.Setenv("YANSHI_S3_BUCKET", "acme-yanshi")
	t.Setenv("YANSHI_S3_ACCESS_KEY_ID", "ak")
	t.Setenv("YANSHI_S3_SECRET_ACCESS_KEY", "sk")

	cfg, err := server.LoadConfig(server.LoadOptions{
		ConfigPath: filepath.Join(dir, "yanshi.yaml"),
	}, reg)
	if err != nil {
		t.Fatalf("LoadConfig on generated selfhost yaml failed: %v", err)
	}
	if _, err := server.Preflight(cfg, reg); err != nil {
		t.Fatalf("Preflight on generated selfhost yaml failed: %v", err)
	}
}
