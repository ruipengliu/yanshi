package server_test

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/server/builtins"
)

type testCapabilityModule struct {
	name       string
	registered atomic.Bool
	started    atomic.Bool
	closed     atomic.Bool
}

func (m *testCapabilityModule) Name() string { return m.name }

func (m *testCapabilityModule) Register(_ context.Context, env server.ModuleContext) error {
	if env.Stores.Log == nil || env.Blobs == nil || env.Secrets == nil || env.Logger == nil {
		return http.ErrNotSupported
	}
	m.registered.Store(true)
	env.MountHTTP("GET /x/module-ping", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("pong:" + m.name))
	}))
	env.Lifecycle.Register(m.name, m)
	return nil
}

func (m *testCapabilityModule) Start(context.Context) error {
	m.started.Store(true)
	return nil
}

func (m *testCapabilityModule) Ready(context.Context) error { return nil }

func (m *testCapabilityModule) Close(context.Context) error {
	m.closed.Store(true)
	return nil
}

func TestCapabilityModuleRegistryAndServeLifecycle(t *testing.T) {
	reg := server.NewRegistry()
	builtins.RegisterAll(reg)

	if err := reg.RegisterCapabilityModule(nil); err == nil {
		t.Fatal("expected error for nil capability module")
	}
	if err := reg.RegisterCapabilityModule(&testCapabilityModule{name: ""}); err == nil {
		t.Fatal("expected error for empty module name")
	}

	mod := &testCapabilityModule{name: "demo-ext"}
	reg.MustRegisterCapabilityModule(mod)
	if err := reg.RegisterCapabilityModule(&testCapabilityModule{name: "demo-ext"}); err == nil {
		t.Fatal("expected duplicate module registration to fail")
	}

	cfg, err := server.LoadConfigBytes(nil, "local", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes: %v", err)
	}
	addr := allocLoopbackAddr(t)
	cfg.Runtime.Addr = addr
	cfg.Strategies.Blob.Config = server.RawYAMLFromValue(map[string]string{"dir": t.TempDir()})
	targetsDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(targetsDir, "assistant.yaml"), []byte(`business_line: dev
id: assistant
version: "1"
default: true
decider:
  url: http://127.0.0.1:1/decide
`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.Sources.Targets = server.SourceSpec{
		Provider: "file",
		Config:   server.RawYAMLFromValue(map[string]any{"dir": targetsDir}),
	}

	app := server.NewApp(reg)
	app.SetOutput(io.Discard, io.Discard)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- app.ServeConfig(ctx, cfg)
	}()

	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(5 * time.Second)
	var body string
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + addr + "/x/module-ping")
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				body = string(b)
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if body != "pong:demo-ext" {
		t.Fatalf("GET /x/module-ping = %q, want pong:demo-ext", body)
	}
	if !mod.registered.Load() || !mod.started.Load() {
		t.Fatalf("expected module registered & started: reg=%t start=%t", mod.registered.Load(), mod.started.Load())
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServeConfig shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeConfig did not stop in time")
	}
	if !mod.closed.Load() {
		t.Fatal("expected capability module Close to be invoked on graceful shutdown")
	}
}
