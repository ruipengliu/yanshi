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

// TestExternalNonPGDriverFullEndToEnd proves a completely non-PG, zero-internal
// StorageProvider (plus custom EventBus and LiveBus) can register via
// server.Registry and drive migrate, outbox rotate-epoch, reshard, and live
// HTTP serving + /readyz health toggling + session creation end-to-end.
func TestExternalNonPGDriverFullEndToEnd(t *testing.T) {
	reg := server.NewRegistry()
	builtins.RegisterAll(reg)

	fakeDB := storagetest.NewFakeProvider()
	reg.MustRegisterStorage("company-db", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true, SupportsSharding: true}, nil
		},
	}, fakeDB)

	customEventBusUsed := false
	reg.MustRegisterEventBus("company-mq", server.StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, _ eventbus.OpenOptions) (eventbus.Bus, error) {
		customEventBusUsed = true
		return eventbus.NewMemBus(), nil
	})

	customLiveBusUsed := false
	reg.MustRegisterLiveBus("company-live", server.StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, opts livebus.BuildOptions) (livebus.BuildResult, error) {
		customLiveBusUsed = true
		return livebus.BuildResult{Bus: opts.Local}, nil
	})

	// Register a company-cloud-dev profile using our non-PG driver & custom buses.
	profile := builtins.LocalProfile()
	profile.Name = "company-cloud-dev"
	profile.Defaults.Profile = "company-cloud-dev"
	profile.Defaults.Strategies.Storage = server.StrategySpec{Provider: "company-db"}
	profile.Defaults.Strategies.EventBus = server.StrategySpec{Provider: "company-mq"}
	profile.Defaults.Strategies.LiveBus = server.StrategySpec{Provider: "company-live"}
	reg.MustRegisterProfile(profile)

	cfg, err := server.LoadConfigBytes(nil, "company-cloud-dev", nil, reg)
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

	// 1. Migrate runs through company-db without PostgreSQL.
	if err := app.MigrateConfig(t.Context(), cfg); err != nil {
		t.Fatalf("MigrateConfig: %v", err)
	}
	if fakeDB.MigrationsRun != 1 || !strings.Contains(out.String(), "fake-nonpg migrated") {
		t.Fatalf("unexpected migrate result: runs=%d out=%q", fakeDB.MigrationsRun, out.String())
	}

	// 2. Outbox RotateEpoch runs through company-db without PostgreSQL.
	out.Reset()
	if err := app.RotateOutboxEpoch(t.Context(), cfg, true, &out); err != nil {
		t.Fatalf("RotateOutboxEpoch: %v", err)
	}
	if fakeDB.EpochRotations != 1 || !strings.Contains(out.String(), "fake-nonpg outbox epoch rotated") {
		t.Fatalf("unexpected rotate result: count=%d out=%q", fakeDB.EpochRotations, out.String())
	}

	// 3. Reshard runs through company-db without PostgreSQL.
	out.Reset()
	if err := app.Reshard(t.Context(), []string{
		"-profile", "company-cloud-dev",
		"-from-shard", "0", "-to-shard", "1",
		"-slots", "0-7", "-target-shard", "1", "-dry-run",
	}); err != nil {
		t.Fatalf("Reshard: %v", err)
	}
	if fakeDB.ReshardMoves != 1 || !strings.Contains(out.String(), `"move_id": "fake-move-1"`) {
		t.Fatalf("unexpected reshard result: moves=%d out=%q", fakeDB.ReshardMoves, out.String())
	}

	// 4. ServeConfig boots full Yanshi HTTP gateway + worker on company-db.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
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
		t.Fatalf("server with non-PG company-db never became ready (err=%v)", <-serveDone)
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

	// Create a real session through the gateway HTTP API and verify it persists in company-db.
	reqBody := `{"business_line":"dev","end_user":"u-nonpg","target_id":"assistant","target_version":"1"}`
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/v2/sessions", strings.NewReader(reqBody))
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
		t.Fatalf("POST /v2/sessions: %v", err)
	}
	bodyBytes, _ := io.ReadAll(createResp.Body)
	_ = createResp.Body.Close()
	if createResp.StatusCode != http.StatusOK && createResp.StatusCode != http.StatusCreated {
		cancelServe()
		<-serveDone
		t.Fatalf("POST /v2/sessions status = %d body=%s", createResp.StatusCode, string(bodyBytes))
	}
	if !strings.Contains(string(bodyBytes), `"session_id"`) && !strings.Contains(string(bodyBytes), `"sessionId"`) {
		cancelServe()
		<-serveDone
		t.Fatalf("unexpected POST /v2/sessions response: %s", string(bodyBytes))
	}
	// Extract session ID and verify events were actually committed into the non-PG driver.
	var created struct {
		SessionID string `json:"session_id"`
		CamelID   string `json:"sessionId"`
	}
	_ = json.Unmarshal(bodyBytes, &created)
	sid := created.SessionID
	if sid == "" {
		sid = created.CamelID
	}
	if sid == "" || fakeDB.LastBackend == nil || fakeDB.LastBackend.EventCount(sid) < 1 {
		cancelServe()
		<-serveDone
		t.Fatalf("expected session events persisted in company-db, sid=%q count=%d body=%s", sid, fakeDB.LastBackend.EventCount(sid), string(bodyBytes))
	}

	cancelServe()
	if err := <-serveDone; err != nil {
		t.Fatalf("ServeConfig shutdown error: %v", err)
	}
}
