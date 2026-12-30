package server_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/server/builtins"
	"github.com/ruipengliu/yanshi/spi"
	spimodel "github.com/ruipengliu/yanshi/spi/model"
	spispeech "github.com/ruipengliu/yanshi/spi/speech"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

type stubSpeechProvider struct {
	text string
	pcm  []byte
	rate int
}

func (s stubSpeechProvider) Transcribe(context.Context, []byte, string, string) (string, time.Duration, error) {
	return s.text, 2 * time.Second, nil
}

func (s stubSpeechProvider) Synthesize(context.Context, string, string, string) ([]byte, int, error) {
	return s.pcm, s.rate, nil
}

type externalMeterModel struct {
	mu          sync.Mutex
	records     []spimodel.UsageRecord
	quotaDenied atomic.Bool
}

func newDefaultWave3Registry() *server.Registry {
	reg := server.NewRegistry()
	builtins.RegisterAll(reg)
	return reg
}

func (m *externalMeterModel) Generate(_ context.Context, req *spimodel.Request, _ func(spimodel.Delta)) (*spimodel.Response, error) {
	return &spimodel.Response{
		Content: []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "ok"}}}},
		Model:   req.Model,
		Usage:   &v2.Usage{InputTokens: 120, CachedInputTokens: 20, OutputTokens: 35},
	}, nil
}

func (m *externalMeterModel) ReportUsage(_ context.Context, rec spimodel.UsageRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = append(m.records, rec)
	return nil
}

func (m *externalMeterModel) CheckQuota(_ context.Context, _ spi.TenantContext) error {
	if m.quotaDenied.Load() {
		return spimodel.ErrQuotaExceeded
	}
	return nil
}

func (m *externalMeterModel) Records() []spimodel.UsageRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]spimodel.UsageRecord(nil), m.records...)
}

func startWave3Server(t *testing.T, reg *server.Registry, yamlCfg string) (baseURL string, cancel func()) {
	t.Helper()
	cfg, err := server.LoadConfigBytes([]byte(yamlCfg), "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes: %v", err)
	}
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

func doWave3JSON(t *testing.T, method, url, body string) (*http.Response, string) {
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

func createWave3Session(t *testing.T, baseURL string) string {
	t.Helper()
	resp, body := doWave3JSON(t, http.MethodPost, baseURL+"/v2/sessions",
		`{"business_line":"dev","end_user":"u1","target_id":"assistant","target_version":"1"}`)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v2/sessions: status=%d body=%s", resp.StatusCode, body)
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

func TestWave3SpeechDisabledByDefaultAndOptInSPI(t *testing.T) {
	// 1. Default local profile leaves strategies.speech unset -> 501 Not Implemented.
	regDefault := newDefaultWave3Registry()
	addr1 := allocLoopbackAddr(t)
	base1, stop1 := startWave3Server(t, regDefault, `
version: 2
profile: local
runtime:
  addr: "`+addr1+`"
`)
	sid1 := createWave3Session(t, base1)
	if resp, body := doWave3JSON(t, http.MethodPost, base1+"/v2/sessions/"+sid1+"/transcriptions", "fake-wav"); resp.StatusCode != http.StatusNotImplemented {
		stop1()
		t.Fatalf("expected 501 for /transcriptions when speech unset, got %d body=%s", resp.StatusCode, body)
	}
	if resp, body := doWave3JSON(t, http.MethodPost, base1+"/v2/sessions/"+sid1+"/executions/exec-1/speech", ""); resp.StatusCode != http.StatusNotImplemented {
		stop1()
		t.Fatalf("expected 501 for /speech when speech unset, got %d body=%s", resp.StatusCode, body)
	}
	stop1()

	// 2. Opt-in custom spi/speech provider -> 200 OK with transcribed text.
	regOptIn := newDefaultWave3Registry()
	regOptIn.MustRegisterSpeech("company-speech", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spispeech.BuildOptions) (spispeech.Provider, error) {
		return stubSpeechProvider{text: "hello from custom spi speech", pcm: []byte{0, 1, 2, 3}, rate: 16000}, nil
	})
	addr2 := allocLoopbackAddr(t)
	base2, stop2 := startWave3Server(t, regOptIn, `
version: 2
profile: local
runtime:
  addr: "`+addr2+`"
strategies:
  speech:
    provider: company-speech
`)
	defer stop2()
	sid2 := createWave3Session(t, base2)
	resp, body := doWave3JSON(t, http.MethodPost, base2+"/v2/sessions/"+sid2+"/transcriptions", "fake-wav")
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, "hello from custom spi speech") {
		t.Fatalf("expected 200 from custom spi/speech provider, got %d body=%s", resp.StatusCode, body)
	}
}

func TestWave3SchedulesOptOutAndCatalogExclusion(t *testing.T) {
	// Kernel wiring excludes the built-in "schedule" local tool when DisableSchedules is true.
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

	// HTTP gateway returns 501 Not Implemented on /schedules endpoints when runtime.features.schedules=false.
	reg := newDefaultWave3Registry()
	addr := allocLoopbackAddr(t)
	base, stop := startWave3Server(t, reg, `
version: 2
profile: local
runtime:
  addr: "`+addr+`"
  features:
    schedules: false
`)
	defer stop()
	sid := createWave3Session(t, base)
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPost, "/v2/sessions/" + sid + "/schedules", `{"input":"ping","at":"2030-01-01T00:00:00Z","time_zone":"UTC"}`},
		{http.MethodGet, "/v2/sessions/" + sid + "/schedules", ""},
		{http.MethodDelete, "/v2/sessions/" + sid + "/schedules/sched-1", ""},
	} {
		if resp, body := doWave3JSON(t, tc.method, base+tc.path, tc.body); resp.StatusCode != http.StatusNotImplemented {
			t.Fatalf("expected 501 for disabled schedule route %s %s, got %d body=%s", tc.method, tc.path, resp.StatusCode, body)
		}
	}
}

func TestWave3ExternalUsageReporterAndQuotaCheckerWithoutLocalUsageStore(t *testing.T) {
	devTarget, closeDecider, err := server.StartDevDecider()
	if err != nil {
		t.Fatalf("StartDevDecider: %v", err)
	}
	defer closeDecider()
	targetsDir := t.TempDir()
	targetYAML := "business_line: dev\nid: assistant\nversion: \"1\"\ndefault: true\ndecider:\n  url: " + devTarget.Decider.URL + "\n"
	if err := os.WriteFile(targetsDir+"/assistant.yaml", []byte(targetYAML), 0o600); err != nil {
		t.Fatalf("write target yaml: %v", err)
	}

	reg := newDefaultWave3Registry()
	fakeDB := &storagetest.FakeProvider{}
	reg.MustRegisterStorage("core-only-db", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true}, nil
		},
	}, fakeDB)

	extModel := &externalMeterModel{}
	reg.MustRegisterModel("corp-meter-gw", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spimodel.BuildOptions) (spimodel.Result, error) {
		return spimodel.Result{
			Provider:      extModel,
			UsageReporter: extModel,
			Quotas:        extModel,
		}, nil
	})
	// Speech provider wired so we can exercise Gateway metering end-to-end without needing a remote LLM decider.
	reg.MustRegisterSpeech("corp-speech", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spispeech.BuildOptions) (spispeech.Provider, error) {
		return stubSpeechProvider{text: "metered voice", pcm: []byte{0, 1}, rate: 16000}, nil
	})

	addr := allocLoopbackAddr(t)
	base, stop := startWave3Server(t, reg, `
version: 2
profile: local
runtime:
  addr: "`+addr+`"
sources:
  targets:
    provider: file
    config:
      dir: "`+targetsDir+`"
      extensions: [".yaml"]
strategies:
  storage:
    provider: core-only-db
  model:
    provider: corp-meter-gw
  speech:
    provider: corp-speech
  notify:
    pusher:
      provider: none
`)
	defer stop()

	// Verify local /v2/usage store is NOT backed by silent memory fallback (returns 501).
	if resp, body := doWave3JSON(t, http.MethodGet, base+"/v2/usage", ""); resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("expected 501 on /v2/usage without local Usage store, got %d body=%s", resp.StatusCode, body)
	}

	sid := createWave3Session(t, base)

	// 1. QuotaChecker rejects with spimodel.ErrQuotaExceeded -> mapped to HTTP 429 Too Many Requests!
	extModel.quotaDenied.Store(true)
	if resp, body := doWave3JSON(t, http.MethodPost, base+"/v2/sessions/"+sid+"/inputs", `{"text":"blocked by external quota","input_id":"in-q1"}`); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 from external QuotaChecker, got %d body=%s", resp.StatusCode, body)
	}

	// 2. QuotaChecker allows -> speech call emits raw UsageRecord to UsageReporter even with Usage store == nil and no PriceList!
	extModel.quotaDenied.Store(false)
	if resp, body := doWave3JSON(t, http.MethodPost, base+"/v2/sessions/"+sid+"/transcriptions", "fake-audio-bytes"); resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for speech transcription when quota allowed, got %d body=%s", resp.StatusCode, body)
	}
	recs := extModel.Records()
	if len(recs) == 0 {
		t.Fatal("expected external UsageReporter to receive raw UsageRecord without local Usage store or PriceList")
	}
	if recs[0].Kind != string(usage.Speech) || recs[0].Tenant.BusinessLine != "dev" || recs[0].Tenant.EndUser != "u1" || recs[0].InputTokens != 2 {
		t.Fatalf("unexpected UsageRecord: %+v", recs[0])
	}
}

func TestWave3ConsoleOmittedWhenExtensionNotRegistered(t *testing.T) {
	reg := server.NewRegistry()
	def := newDefaultWave3Registry()
	cfg := &server.Config{Version: server.SchemaVersion}
	trueVal := true
	cfg.Runtime.Debug.Console = &trueVal

	// Default registry has dev-console registered -> /console present when debug.console=true.
	extsWithConsole, err := def.HTTPExtensions(cfg)
	if err != nil {
		t.Fatalf("def.HTTPExtensions: %v", err)
	}
	if extsWithConsole["/console"] == nil {
		t.Fatal("expected /console extension when dev-console is registered and debug.console=true")
	}

	// Clean registry without dev-console -> /console absent even when debug.console=true.
	extsLean, err := reg.HTTPExtensions(cfg)
	if err != nil {
		t.Fatalf("reg.HTTPExtensions: %v", err)
	}
	if extsLean["/console"] != nil {
		t.Fatal("expected /console extension to be omitted when dev-console is not registered")
	}
}
