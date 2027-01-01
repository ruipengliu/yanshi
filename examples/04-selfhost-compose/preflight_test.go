package selfhostexample_test

import (
	"os"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/server/builtins"
)

// 核验示例与生产预检契约，保留对明文端点的拒绝。
func TestSelfhostExampleConfigPassesProductionPreflight(t *testing.T) {
	t.Setenv("YANSHI_PG_DSN", "postgres://yanshi@postgres:5432/yanshi?sslmode=disable")
	t.Setenv("YANSHI_S3_ACCESS_KEY_ID", "ci-access-key")
	t.Setenv("YANSHI_S3_SECRET_ACCESS_KEY", "ci-secret-key")

	reg := server.NewRegistry()
	builtins.RegisterAll(reg)
	raw, err := os.ReadFile("yanshi.selfhost.yaml")
	if err != nil {
		t.Fatalf("read yanshi.selfhost.yaml: %v", err)
	}
	for _, host := range []string{"minio-tls:9000", "jaeger-tls:4318/v1/traces"} {
		endpoint := "https://" + host
		if !strings.Contains(string(raw), endpoint) {
			t.Fatalf("missing %s", endpoint)
		}
		invalid := strings.ReplaceAll(string(raw), endpoint, "http://"+host)
		if bad, err := server.LoadConfigBytes([]byte(invalid), "", nil, reg); err == nil {
			if _, err := server.Preflight(bad, reg); err == nil {
				t.Fatal("plaintext endpoint accepted")
			}
		}
	}
	cfg, err := server.LoadConfigBytes(raw, "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes: %v", err)
	}
	if cfg.Profile != builtins.SelfhostProfileName || !cfg.IsProduction() {
		t.Fatalf("expected production selfhost profile, got profile=%q prod=%v", cfg.Profile, cfg.IsProduction())
	}
	if _, err := server.Preflight(cfg, reg); err != nil {
		t.Fatalf("Preflight failed: %v", err)
	}
}

func TestComposeWiring(t *testing.T) {
	read := func(name string) string {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	compose := read("docker-compose.selfhost.yaml")
	for _, roles := range []string{"gateway", "worker,janitor"} {
		if !strings.Contains(compose, `"-roles", "`+roles+`"`) {
			t.Fatalf("missing roles %s", roles)
		}
	}
	for _, setting := range []string{
		"postgres://yanshi@postgres:5432/yanshi?sslmode=disable",
		"PGPASSWORD: ${YANSHI_PG_PASSWORD:-change-me-in-production}",
		"YANSHI_SESSION_KEY_SECRET: ${YANSHI_SESSION_KEY_SECRET:-replace-with-32-byte-production-session-key-secret}",
		"SSL_CERT_DIR: /etc/ssl/certs:/etc/yanshi/certs",
	} {
		if strings.Count(compose, setting) != 2 {
			t.Fatalf("inconsistent environment: %s", setting)
		}
	}
	tls := read("tls.conf")
	for _, host := range []string{"minio:9000", "jaeger:4318"} {
		if !strings.Contains(tls, "proxy_pass http://"+host+";") {
			t.Fatalf("missing upstream %s", host)
		}
	}
}
