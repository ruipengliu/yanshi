package cli

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/coder/websocket"

	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

func TestLoadProvidersRealtimeURLValidation(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(bad, []byte(`
providers:
  - name: customrt
    base_url: https://example.com/v1
    realtime_url: ftp://example.com/ws
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadProviders(bad); err == nil || !strings.Contains(err.Error(), "realtime_url") {
		t.Fatalf("expected realtime_url validation error, got %v", err)
	}
}

func TestProvidersRealtimeGatewayDialsCustomProvider(t *testing.T) {
	gotAuth := make(chan string, 1)
	gotHeader := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth <- r.Header.Get("Authorization")
		gotHeader <- r.Header.Get("X-Custom-Tenant")
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()
		_, _, _ = conn.Read(r.Context())
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/realtime"
	t.Setenv("TEST_CUSTOM_RT_KEY", "rt-secret-token")
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "providers.yaml")
	content := `
providers:
  - name: customrt
    base_url: ` + srv.URL + `
    realtime_url: ` + wsURL + `
    api_key_env: TEST_CUSTOM_RT_KEY
    headers:
      X-Custom-Tenant: acme
`
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	providers, err := LoadProviders(cfgPath)
	if err != nil {
		t.Fatalf("LoadProviders: %v", err)
	}
	gw := providers.RealtimeGateway(nil)
	sess, err := gw.Open(context.Background(), "customrt/voice-v1", realtime.Config{Instructions: "hi"})
	if err != nil {
		t.Fatalf("gw.Open: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if auth := <-gotAuth; auth != "Bearer rt-secret-token" {
		t.Fatalf("Authorization = %q, want Bearer rt-secret-token", auth)
	}
	if tenant := <-gotHeader; tenant != "acme" {
		t.Fatalf("X-Custom-Tenant = %q, want acme", tenant)
	}
}
