package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/server/builtins"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/livebus"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

func allocLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// TestExternalNonPGDriverFullEndToEnd proves a completely non-PG, zero-internal
// StorageProvider (plus custom EventBus and LiveBus) can register via
// server.Registry and drive migrate, outbox rotate-epoch, and live HTTP
// serving + /readyz health toggling + session creation end-to-end.
func TestExternalNonPGDriverFullEndToEnd(t *testing.T) {
	reg := server.NewRegistry()
	builtins.RegisterAll(reg)

	fakeDB := storagetest.NewFakeProvider()
	reg.MustRegisterStorage("custom-db", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true}, nil
		},
	}, fakeDB)

	customEventBusUsed := false
	reg.MustRegisterEventBus("custom-mq", server.StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, _ eventbus.OpenOptions) (eventbus.Bus, error) {
		customEventBusUsed = true
		return eventbus.NewMemBus(), nil
	})

	customLiveBusUsed := false
	reg.MustRegisterLiveBus("custom-live", server.StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, opts livebus.BuildOptions) (livebus.BuildResult, error) {
		customLiveBusUsed = true
		return livebus.BuildResult{Bus: opts.Local}, nil
	})

	profile := builtins.LocalProfile()
	profile.Name = "custom-dev"
	profile.Defaults.Profile = "custom-dev"
	profile.Defaults.Strategies.Storage = server.StrategySpec{Provider: "custom-db"}
	profile.Defaults.Strategies.EventBus = server.StrategySpec{Provider: "custom-mq"}
	profile.Defaults.Strategies.LiveBus = server.StrategySpec{Provider: "custom-live"}
	reg.MustRegisterProfile(profile)

	cfg, err := server.LoadConfigBytes(nil, "custom-dev", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes: %v", err)
	}
	cfg.Strategies.Blob.Config = server.RawYAMLFromValue(map[string]string{"dir": t.TempDir()})
	targetsDir := t.TempDir()
	targetYAML := `business_line: dev
id: assistant
version: "1"
default: true
decider:
  url: http://127.0.0.1:1/decide
`
	if err := os.WriteFile(filepath.Join(targetsDir, "assistant.yaml"), []byte(targetYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.Sources.Targets = server.SourceSpec{
		Provider: "file",
		Config:   server.RawYAMLFromValue(map[string]any{"dirs": []string{targetsDir}}),
	}

	var out bytes.Buffer
	app := server.NewApp(reg)
	app.SetOutput(&out, io.Discard)

	// 1. Migrate runs through custom-db without PostgreSQL.
	if err := app.MigrateConfig(t.Context(), cfg); err != nil {
		t.Fatalf("MigrateConfig: %v", err)
	}
	if fakeDB.MigrationsRun != 1 || !strings.Contains(out.String(), "fake-nonpg migrated") {
		t.Fatalf("unexpected migrate result: runs=%d out=%q", fakeDB.MigrationsRun, out.String())
	}

	// 2. Outbox RotateEpoch runs through custom-db without PostgreSQL.
	out.Reset()
	if err := app.RotateOutboxEpoch(t.Context(), cfg, true, &out); err != nil {
		t.Fatalf("RotateOutboxEpoch: %v", err)
	}
	if fakeDB.EpochRotations != 1 || !strings.Contains(out.String(), "fake-nonpg outbox epoch rotated") {
		t.Fatalf("unexpected rotate result: count=%d out=%q", fakeDB.EpochRotations, out.String())
	}

	// 3. ServeConfig boots full Yanshi HTTP gateway + worker on custom-db.
	addr := allocLoopbackAddr(t)
	cfg.Runtime.Addr = addr

	serveCtx, cancelServe := context.WithCancel(t.Context())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- app.ServeConfig(serveCtx, cfg)
	}()

	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(5 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + addr + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !ready {
		cancelServe()
		t.Fatalf("server with non-PG custom-db never became ready (err=%v)", <-serveDone)
	}
	if !customEventBusUsed || !customLiveBusUsed {
		cancelServe()
		<-serveDone
		t.Fatalf("custom buses not invoked: eventbus=%v livebus=%v", customEventBusUsed, customLiveBusUsed)
	}

	// Verify /readyz reflects non-PG backend HealthChecker failure (fail-closed).
	fakeDB.ForceUnhealthy.Store(true)
	resp, err := client.Get("http://" + addr + "/readyz")
	if err != nil {
		cancelServe()
		<-serveDone
		t.Fatalf("GET /readyz unhealthy: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		cancelServe()
		<-serveDone
		t.Fatalf("expected /readyz 503 when non-PG backend unhealthy, got %d", resp.StatusCode)
	}
	fakeDB.ForceUnhealthy.Store(false)

	// Create a real session through the v1 gateway HTTP API and verify it persists in custom-db.
	reqBody := `{"businessLine":"dev","endUser":"u-nonpg","targetId":"assistant","targetVersion":"1"}`
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/v1/sessions", strings.NewReader(reqBody))
	if err != nil {
		cancelServe()
		<-serveDone
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer dev")
	createResp, err := client.Do(req)
	if err != nil {
		cancelServe()
		<-serveDone
		t.Fatalf("POST /v1/sessions: %v", err)
	}
	bodyBytes, _ := io.ReadAll(createResp.Body)
	_ = createResp.Body.Close()
	if createResp.StatusCode != http.StatusOK && createResp.StatusCode != http.StatusCreated {
		cancelServe()
		<-serveDone
		t.Fatalf("POST /v1/sessions status = %d body=%s", createResp.StatusCode, string(bodyBytes))
	}
	var created struct {
		SessionID string `json:"session_id"`
		CamelID   string `json:"sessionId"`
	}
	_ = json.Unmarshal(bodyBytes, &created)
	sid := created.SessionID
	if sid == "" {
		sid = created.CamelID
	}
	if fakeDB.LastBackend == nil {
		cancelServe()
		<-serveDone
		t.Fatal("custom backend was not opened")
	}
	core := fakeDB.LastBackend.CoreStores()
	if err := core.ValidateForRoles(true, map[spi.Role]bool{spi.RoleJanitor: true}); err != nil {
		cancelServe()
		<-serveDone
		t.Fatal(err)
	}
	events, err := core.Log.Read(t.Context(), sid, 0, 1)
	if err != nil || sid == "" || len(events) != 1 || events[0].GetSessionCreated() == nil {
		cancelServe()
		<-serveDone
		t.Fatalf("custom ledger missing session creation: %v", err)
	}

	cancelServe()
	if err := <-serveDone; err != nil {
		t.Fatalf("ServeConfig shutdown error: %v", err)
	}
}

// TestFileStorageMigrateServeRestartAndDoctor verifies zero-Docker durable "file"
// storage survives migrate, live serve, clean shutdown, read-only doctor,
// outbox epoch rotation, and restart with session state preserved.
func TestFileStorageMigrateServeRestartAndDoctor(t *testing.T) {
	reg := server.NewRegistry()
	builtins.RegisterAll(reg)

	dataDir := t.TempDir()
	blobDir := t.TempDir()
	targetsDir := t.TempDir()
	targetYAML := `business_line: dev
id: assistant
version: "1"
default: true
decider:
  url: http://127.0.0.1:1/decide
`
	if err := os.WriteFile(filepath.Join(targetsDir, "assistant.yaml"), []byte(targetYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := server.LoadConfigBytes(nil, "local", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes: %v", err)
	}
	cfg.Strategies.Storage = server.StrategySpec{
		Provider: "file",
		Config:   server.RawYAMLFromValue(map[string]string{"dir": dataDir}),
	}
	cfg.Strategies.Blob.Config = server.RawYAMLFromValue(map[string]string{"dir": blobDir})
	cfg.Sources.Targets = server.SourceSpec{
		Provider: "file",
		Config:   server.RawYAMLFromValue(map[string]any{"dirs": []string{targetsDir}}),
	}

	var out bytes.Buffer
	app := server.NewApp(reg)
	app.SetOutput(&out, io.Discard)

	// 1. Migrate initializes the durable file directory.
	if err := app.MigrateConfig(t.Context(), cfg); err != nil {
		t.Fatalf("MigrateConfig: %v", err)
	}

	startServe := func() (string, context.CancelFunc, <-chan error) {
		addr := allocLoopbackAddr(t)
		cfg.Runtime.Addr = addr
		serveCtx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- app.ServeConfig(serveCtx, cfg) }()

		client := &http.Client{Timeout: 2 * time.Second}
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			resp, err := client.Get("http://" + addr + "/readyz")
			if err == nil {
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return addr, cancel, done
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		cancel()
		t.Fatalf("file-storage server never became ready (err=%v)", <-done)
		return "", nil, nil
	}

	client := &http.Client{Timeout: 2 * time.Second}

	// 2. First serve creates a session and shuts down cleanly.
	addr1, cancel1, done1 := startServe()
	reqBody := `{"businessLine":"dev","endUser":"u-file","targetId":"assistant","targetVersion":"1"}`
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr1+"/v1/sessions", strings.NewReader(reqBody))
	if err != nil {
		cancel1()
		<-done1
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer dev")
	resp, err := client.Do(req)
	if err != nil {
		cancel1()
		<-done1
		t.Fatalf("POST /v1/sessions: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		cancel1()
		<-done1
		t.Fatalf("POST /v1/sessions status = %d body=%s", resp.StatusCode, string(bodyBytes))
	}
	var created struct {
		SessionID string `json:"session_id"`
		CamelID   string `json:"sessionId"`
	}
	_ = json.Unmarshal(bodyBytes, &created)
	sid := created.SessionID
	if sid == "" {
		sid = created.CamelID
	}
	if sid == "" {
		cancel1()
		<-done1
		t.Fatalf("empty session id in response: %s", string(bodyBytes))
	}
	cancel1()
	if err := <-done1; err != nil {
		t.Fatalf("first ServeConfig shutdown error: %v", err)
	}

	// 3. Read-only doctor succeeds on persisted directory.
	out.Reset()
	rep := app.DoctorConfig(t.Context(), cfg, server.DoctorOptions{})
	if !rep.OK {
		t.Fatalf("DoctorConfig failed: %+v (out=%s)", rep, out.String())
	}

	// 4. Outbox epoch rotation works on persisted directory.
	out.Reset()
	if err := app.RotateOutboxEpoch(t.Context(), cfg, true, &out); err != nil {
		t.Fatalf("RotateOutboxEpoch: %v", err)
	}

	// 5. Restart reads back the persisted session.
	addr2, cancel2, done2 := startServe()
	defer func() {
		cancel2()
		if err := <-done2; err != nil {
			t.Fatalf("second ServeConfig shutdown error: %v", err)
		}
	}()
	getReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr2+"/v1/sessions/"+sid, nil)
	if err != nil {
		t.Fatal(err)
	}
	getReq.Header.Set("Authorization", "Bearer dev")
	getResp, err := client.Do(getReq)
	if err != nil {
		t.Fatalf("GET /v1/sessions/%s: %v", sid, err)
	}
	getBody, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/sessions/%s after restart = %d body=%s", sid, getResp.StatusCode, string(getBody))
	}
}
