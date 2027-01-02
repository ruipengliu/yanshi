package server_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/server/builtins"
)

func newDefaultServerRegistry() *server.Registry {
	reg := server.NewRegistry()
	builtins.RegisterAll(reg)
	return reg
}

func startTestServer(t *testing.T, reg *server.Registry, yamlCfg string) (baseURL string, cancel func()) {
	t.Helper()
	cfg, err := server.LoadConfigBytes([]byte(yamlCfg), "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes: %v", err)
	}
	cfg.Strategies.Blob.Config = server.RawYAMLFromValue(map[string]string{"dir": t.TempDir()})
	app := server.NewApp(reg)
	app.SetOutput(io.Discard, io.Discard)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- app.ServeConfig(ctx, cfg) }()

	client := &http.Client{Timeout: 2 * time.Second}
	url := "http://" + cfg.Runtime.Addr
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(url + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return url, func() {
					stop()
					if err := <-done; err != nil {
						t.Errorf("ServeConfig shutdown: %v", err)
					}
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	t.Fatalf("server never became ready: %v", <-done)
	return "", nil
}

func doTestJSON(t *testing.T, method, url, body string) (*http.Response, string) {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, r)
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer dev")
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp, string(b)
}

func createTestSession(t *testing.T, baseURL string) string {
	t.Helper()
	resp, body := doTestJSON(t, http.MethodPost, baseURL+"/v1/sessions",
		`{"businessLine":"dev","endUser":"u1","targetId":"assistant","targetVersion":"1"}`)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/sessions: status=%d body=%s", resp.StatusCode, body)
	}
	var out struct {
		SessionID string `json:"session_id"`
		CamelID   string `json:"sessionId"`
	}
	_ = json.Unmarshal([]byte(body), &out)
	if out.SessionID != "" {
		return out.SessionID
	}
	if out.CamelID == "" {
		t.Fatalf("missing session_id in %s", body)
	}
	return out.CamelID
}

func TestSchedulesOptOutAndCatalogExclusion(t *testing.T) {
	stores := wiring.Memory(clock.Real{})
	kEnabled := wiring.New(stores, wiring.Options{Clock: clock.Real{}})
	kDisabled := wiring.New(stores, wiring.Options{
		Clock:  clock.Real{},
		Limits: wiring.LimitOptions{DisableSchedules: true},
	})
	hasScheduleTool := func(k *wiring.Kernel) bool {
		if k.Catalog == nil || k.Catalog.Local == nil {
			return false
		}
		_, ok := k.Catalog.Local.Get("schedule")
		return ok
	}
	if !hasScheduleTool(kEnabled) {
		t.Fatal("expected built-in schedule tool when DisableSchedules=false")
	}
	if hasScheduleTool(kDisabled) {
		t.Fatal("expected built-in schedule tool to be omitted when DisableSchedules=true")
	}

	reg := newDefaultServerRegistry()
	addr := allocLoopbackAddr(t)
	base, stop := startTestServer(t, reg, `
version: 1
profile: local
runtime:
  addr: "`+addr+`"
  features:
    schedules: false
`)
	defer stop()
	sid := createTestSession(t, base)
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPost, "/v1/sessions/" + sid + "/schedules", `{"input":"ping","dueAt":"2030-01-01T00:00:00Z"}`},
		{http.MethodGet, "/v1/sessions/" + sid + "/schedules", ""},
		{http.MethodDelete, "/v1/sessions/" + sid + "/schedules/sched-1", ""},
	} {
		if resp, body := doTestJSON(t, tc.method, base+tc.path, tc.body); resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("expected 404/405 for removed schedule route %s %s, got %d body=%s", tc.method, tc.path, resp.StatusCode, body)
		}
	}
}

func TestUnifiedHTTPPolicyFailClosed(t *testing.T) {
	policySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"allow":false,"reason":"blocked_by_policy"}`))
	}))
	defer policySrv.Close()

	reg := newDefaultServerRegistry()
	addr := allocLoopbackAddr(t)
	base, stop := startTestServer(t, reg, `
version: 1
profile: local
runtime:
  addr: "`+addr+`"
strategies:
  policy:
    provider: http
    config:
      url: "`+policySrv.URL+`"
`)
	defer stop()
	sid := createTestSession(t, base)
	if resp, body := doTestJSON(t, http.MethodPost, base+"/v1/sessions/"+sid+"/inputs", `{"text":"hello","inputId":"in-1"}`); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 when external policy denies input, got %d body=%s", resp.StatusCode, body)
	}
}
