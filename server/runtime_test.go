package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
	spikms "github.com/ruipengliu/yanshi/spi/kms"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
	spistorage "github.com/ruipengliu/yanshi/spi/storage"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

type stubBlobStore struct {
	mu   sync.RWMutex
	data map[string][]byte
}

func (s *stubBlobStore) Put(_ context.Context, key string, r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.data == nil {
		s.data = make(map[string][]byte)
	}
	s.data[key] = b
	s.mu.Unlock()
	return nil
}

func (s *stubBlobStore) Get(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.RLock()
	b, ok := s.data[key]
	s.mu.RUnlock()
	if !ok {
		return nil, spiblob.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(bytes.Clone(b))), nil
}

func (s *stubBlobStore) Copy(_ context.Context, src, dst string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.data[src]
	if !ok {
		return spiblob.ErrNotFound
	}
	s.data[dst] = bytes.Clone(b)
	return nil
}

func (s *stubBlobStore) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	delete(s.data, key)
	s.mu.Unlock()
	return nil
}

type stubSecretsStore struct{}

func (stubSecretsStore) Resolve(context.Context, string) ([]byte, error) {
	return nil, spisecrets.ErrNotFound
}
func (stubSecretsStore) SessionKeySecret(context.Context) ([]byte, error) { return nil, nil }
func (stubSecretsStore) OutboxKeys(context.Context) (spisecrets.OutboxKeyRing, error) {
	return spisecrets.OutboxKeyRing{}, nil
}

type stubRateLimiter struct{}

func (stubRateLimiter) AllowRequest(context.Context, spi.TenantContext) (bool, error) {
	return true, nil
}
func (stubRateLimiter) AcquireStream(context.Context, spi.TenantContext) (func(), bool, error) {
	return func() {}, true, nil
}

func readReloadErrors(t *testing.T) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.ReleaseReloadErrors.WithLabelValues().Write(&m); err != nil {
		t.Fatalf("read ReleaseReloadErrors: %v", err)
	}
	return m.GetCounter().GetValue()
}

type channelByteSource struct {
	mu      sync.Mutex
	initial spiconfig.DocumentSnapshot
	ch      chan spiconfig.DocumentSnapshot
}

func newChannelByteSource(initial spiconfig.DocumentSnapshot) *channelByteSource {
	return &channelByteSource{initial: initial, ch: make(chan spiconfig.DocumentSnapshot, 8)}
}

func (c *channelByteSource) Load(context.Context) (spiconfig.DocumentSnapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.initial.Clone(), nil
}

func (c *channelByteSource) Watch(ctx context.Context, onChange func(spiconfig.DocumentSnapshot) error) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case doc := <-c.ch:
			_ = onChange(doc.Clone())
		}
	}
}

func (c *channelByteSource) Push(doc spiconfig.DocumentSnapshot) {
	c.ch <- doc
}

func minimalLocalRegistry() *Registry {
	reg := NewRegistry()
	reg.MustRegisterProfile(Profile{
		Name: "local",
		Defaults: Config{
			Version:    SchemaVersion,
			Profile:    "local",
			Production: BoolPtr(false),
			Roles:      []string{"all"},
			Runtime: RuntimeConfig{
				Addr:         "127.0.0.1:0",
				DrainTimeout: "5s",
				LeaseTTL:     "5s",
			},
			Strategies: StrategiesConfig{
				Storage:   StrategySpec{Provider: "memory"},
				Blob:      StrategySpec{Provider: "fs"},
				Auth:      StrategySpec{Provider: "none"},
				KMS:       StrategySpec{Provider: "dev-ephemeral"},
				Secrets:   StrategySpec{Provider: "dev"},
				Policy:    StrategySpec{Provider: "none"},
				RateLimit: StrategySpec{Provider: "memory"},
				Admission: StrategySpec{Provider: "queue"},
				Observability: ObservabilityConfig{
					Logging: StrategySpec{Provider: "slog-text"},
					Tracing: StrategySpec{Provider: "noop"},
					Metrics: StrategySpec{Provider: "prometheus-http"},
				},
			},
		},
	})
	Storage.MustRegister(reg, "memory", StrategyMeta{}, storagetest.NewFakeProvider())
	Blob.MustRegister(reg, "fs", StrategyMeta{}, func(context.Context, spi.RawConfig, spiblob.BuildOptions) (spiblob.Store, error) {
		return &stubBlobStore{}, nil
	})
	Auth.MustRegister(reg, "none", StrategyMeta{}, func(context.Context, spi.RawConfig, spiauth.BuildOptions) (spiauth.Result, error) {
		return spiauth.Result{
			Authenticator: staticSPIAuth{p: spiauth.Principal{Unrestricted: true}},
		}, nil
	})
	KMS.MustRegister(reg, "dev-ephemeral", StrategyMeta{}, func(context.Context, spi.RawConfig, spikms.BuildOptions) (spikms.KeyManager, error) {
		return nil, nil
	})
	Secrets.MustRegister(reg, "dev", StrategyMeta{}, func(context.Context, spi.RawConfig, spisecrets.BuildOptions) (spisecrets.SecretStore, error) {
		return stubSecretsStore{}, nil
	})
	Policy.MustRegister(reg, "none", StrategyMeta{}, func(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.Evaluator, error) {
		return nil, nil
	})
	Admission.MustRegister(reg, "queue", StrategyMeta{}, func(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.AdmissionController, error) {
		return nil, nil
	})
	RateLimit.MustRegister(reg, "memory", StrategyMeta{}, func(context.Context, spi.RawConfig, spiratelimit.BuildOptions) (spiratelimit.Limiter, error) {
		return stubRateLimiter{}, nil
	})
	Logging.MustRegister(reg, "slog-text", StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, out io.Writer) (slog.Handler, error) {
		if out == nil {
			out = io.Discard
		}
		return slog.NewTextHandler(out, nil), nil
	})
	Tracing.MustRegister(reg, "noop", StrategyMeta{}, func(context.Context, spi.RawConfig, spiobs.TracingOptions) (spiobs.SpanExporter, error) {
		return nil, nil
	})
	Metrics.MustRegister(reg, "prometheus-http", StrategyMeta{}, func(context.Context, spi.RawConfig, spiobs.MetricsOptions) (spiobs.MetricsExporter, error) {
		return nil, nil
	})
	return reg
}

func TestInitGeneratesValidYAMLv1Workspace(t *testing.T) {
	reg := minimalLocalRegistry()
	reg.MustRegisterConfigSource("file", func(context.Context, spi.RawConfig) (spiconfig.ByteSource, error) {
		return newChannelByteSource(spiconfig.DocumentSnapshot{}), nil
	})
	app := NewApp(reg)
	var out, errBuf bytes.Buffer
	app.SetOutput(&out, &errBuf)

	dir := t.TempDir()
	if err := app.Init([]string{"-dir", dir, "-business-line", "acme", "-decider-url", "http://127.0.0.1:9123"}); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	if err := app.Init([]string{"-dir", dir}); err == nil {
		t.Fatal("expected Init without -force to reject existing workspace")
	}

	cfg, err := LoadConfig(LoadOptions{ConfigPath: filepath.Join(dir, "yanshi.yaml")}, reg)
	if err != nil {
		t.Fatalf("generated yanshi.yaml failed LoadConfig: %v", err)
	}
	if cfg.Version != SchemaVersion || cfg.Profile != "local" || cfg.Strategies.Storage.Provider != "memory" {
		t.Fatalf("unexpected generated config: %+v", cfg)
	}
	if _, err := Preflight(cfg, reg); err != nil {
		t.Fatalf("generated yanshi.yaml failed Preflight: %v", err)
	}
	lines, err := auth.LoadDir(filepath.Join(dir, "businesslines"))
	if err != nil || len(lines) != 1 || lines[0].Name != "acme" {
		t.Fatalf("generated businesslines invalid: lines=%+v err=%v", lines, err)
	}
	targets, err := target.LoadDir(filepath.Join(dir, "targets"))
	if err != nil {
		t.Fatalf("generated targets invalid: %v", err)
	}
	if _, err := targets.Resolve("acme", "starter", "v1"); err != nil {
		t.Fatalf("generated target missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "README.md")); err != nil {
		t.Fatalf("missing README.md: %v", err)
	}
	if err := app.Init([]string{"-dir", dir, "-force"}); err != nil {
		t.Fatalf("Init -force failed: %v", err)
	}
}

func TestDynamicSourcesHotReloadFailClosedAndAtomic(t *testing.T) {
	targetsSrc := newChannelByteSource(spiconfig.DocumentSnapshot{
		Entries: map[string][]byte{
			"agent.yaml": []byte("business_line: acme\nid: agent\nversion: v1\ndefault: true\ndecider:\n  url: https://example.com/v1\n"),
		},
	})
	blSrc := newChannelByteSource(spiconfig.DocumentSnapshot{
		Entries: map[string][]byte{
			"acme.yaml": []byte("name: acme\nidentity_domain: corp-a\n"),
		},
	})

	cs := &catalogSources{
		targets:       targetsSrc,
		businessLines: blSrc,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	targetsReg, _, err := cs.loadTargets(ctx)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := cs.loadBusinessLines(ctx)
	if err != nil {
		t.Fatal(err)
	}
	idDomains := newDynamicAuthz(nil, nil, nil, false, false, lines)
	clientAccess, err := auth.NewClientAccess(lines)
	if err != nil {
		t.Fatal(err)
	}

	beforeErrs := readReloadErrors(t)
	var wg sync.WaitGroup
	targetDone := make(chan struct{}, 2)
	blDone := make(chan struct{}, 2)

	cs.startWatchers(
		ctx,
		&wg,
		func(doc spiconfig.DocumentSnapshot) error {
			next, err := decodeTargetSnapshot(doc)
			if err != nil {
				return err
			}
			if err := targetsReg.Reload(next); err != nil {
				return err
			}
			targetDone <- struct{}{}
			return nil
		},
		func(doc spiconfig.DocumentSnapshot) error {
			nextLines, err := decodeBusinessLinesSnapshot(doc)
			if err != nil {
				return err
			}
			if err := clientAccess.Reload(nextLines); err != nil {
				return err
			}
			idDomains.UpdateDomains(nextLines)
			blDone <- struct{}{}
			return nil
		},
		nil,
	)

	// Push malformed updates first -> must fail closed and retain v1 state.
	targetsSrc.Push(spiconfig.DocumentSnapshot{Entries: map[string][]byte{"bad.yaml": []byte("not: [valid")}})
	blSrc.Push(spiconfig.DocumentSnapshot{Entries: map[string][]byte{"bad.yaml": []byte("name: bad\nidentity_domain: \" has space \"\n")}})

	// Push valid updates -> must swap atomically.
	targetsSrc.Push(spiconfig.DocumentSnapshot{Entries: map[string][]byte{
		"agent.yaml": []byte("business_line: acme\nid: agent\nversion: v2\ndefault: true\ndecider:\n  url: https://example.com/v2\n"),
	}})
	blSrc.Push(spiconfig.DocumentSnapshot{Entries: map[string][]byte{
		"acme.yaml": []byte("name: acme\nidentity_domain: corp-b\n"),
	}})

	waitCh := func(ch <-chan struct{}, label string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %s hot reload", label)
		}
	}
	waitCh(targetDone, "targets")
	waitCh(blDone, "businesslines")

	cancel()
	wg.Wait()

	if after := readReloadErrors(t); after < beforeErrs+2 {
		t.Fatalf("ReleaseReloadErrors = %v, want >= %v", after, beforeErrs+2)
	}
	if v, err := targetsReg.DefaultVersion("acme", "agent"); err != nil || v != "v2" {
		t.Fatalf("targets DefaultVersion = (%q, %v), want v2", v, err)
	}
	if old, err := targetsReg.Resolve("acme", "agent", "v1"); err != nil || !old.Retired {
		t.Fatalf("expected v1 preserved as retired, got (%+v, %v)", old, err)
	}
	if d, ok := idDomains.IdentityDomain("acme"); !ok || d != "corp-b" {
		t.Fatalf("IdentityDomain = (%q, %v), want (corp-b, true)", d, ok)
	}
}

func TestZeroConfigLocalServeStartsAndDrainsCleanly(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	reg := minimalLocalRegistry()
	app := NewApp(reg)
	app.SetOutput(io.Discard, io.Discard)
	cfg, err := LoadConfigBytes(nil, "local", nil, reg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Runtime.Addr = addr
	cfg.Strategies.Blob.Config = RawYAMLFromValue(map[string]string{"dir": t.TempDir()})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- app.ServeConfig(ctx, cfg)
	}()

	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(5 * time.Second)
	readyOK := false
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + addr + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				readyOK = true
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("ServeConfig returned error: %v", err)
	}
	if !readyOK {
		t.Fatal("server never became ready on /readyz")
	}
}

func TestReadinessAndLifecycleAggregation(t *testing.T) {
	mgr := &LifecycleManager{}
	var readyErr error
	mgr.RegisterReadiness("dep", func(context.Context) error { return readyErr })

	r := &readiness{
		st:        &storageRuntime{},
		lifecycle: mgr,
		serving:   func() bool { return true },
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("readyz status = %d, want 200", rec.Code)
	}
	readyErr = errors.New("backend warming")
	rec2 := httptest.NewRecorder()
	r.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz status when provider unready = %d, want 503", rec2.Code)
	}
	if ct := rec2.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("readyz 503 Content-Type = %q, want application/json", ct)
	}
	if cc := rec2.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("readyz 503 Cache-Control = %q, want no-store", cc)
	}
	var errResp struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("readyz 503 body not valid JSON: %v (%q)", err, rec2.Body.String())
	}
	if errResp.Code != "unavailable" || errResp.Error != "not ready" {
		t.Fatalf("readyz 503 payload = %+v, want code=unavailable error='not ready'", errResp)
	}
	if got := httpShutdownTimeout(2 * time.Second); got != 5*time.Second {
		t.Fatalf("httpShutdownTimeout(2s) = %v, want 5s", got)
	}
	if got := httpShutdownTimeout(30 * time.Second); got != 30*time.Second {
		t.Fatalf("httpShutdownTimeout(30s) = %v, want 30s", got)
	}
	_ = clock.Real{}
}

type lifecycleSecretsStub struct {
	started bool
	closed  bool
}

func (s *lifecycleSecretsStub) Start(context.Context) error {
	s.started = true
	return nil
}

func (s *lifecycleSecretsStub) Close(context.Context) error {
	s.closed = true
	return nil
}

func (s *lifecycleSecretsStub) Resolve(context.Context, string) ([]byte, error) {
	return nil, spisecrets.ErrNotFound
}

func (s *lifecycleSecretsStub) SessionKeySecret(context.Context) ([]byte, error) { return nil, nil }

func (s *lifecycleSecretsStub) OutboxKeys(context.Context) (spisecrets.OutboxKeyRing, error) {
	return spisecrets.OutboxKeyRing{}, nil
}

type lifecycleOpsStorageStub struct {
	check func(spisecrets.SecretStore)
}

func (s lifecycleOpsStorageStub) Open(context.Context, spi.RawConfig, spistorage.OpenOptions) (spistorage.Backend, error) {
	return nil, errors.New("unused")
}

func (s lifecycleOpsStorageStub) Migrate(_ context.Context, _ spi.RawConfig, opts spistorage.OpenOptions, _ io.Writer) error {
	if s.check != nil {
		s.check(opts.Secrets)
	}
	return nil
}

func (s lifecycleOpsStorageStub) RotateOutboxEpoch(_ context.Context, _ spi.RawConfig, opts spistorage.OpenOptions, _ io.Writer) error {
	if s.check != nil {
		s.check(opts.Secrets)
	}
	return nil
}

func TestOpsSecretsLifecycleStarterAndCloser(t *testing.T) {
	for _, op := range []string{"migrate", "rotate"} {
		t.Run(op, func(t *testing.T) {
			var sec *lifecycleSecretsStub
			var sawStarted, sawNotClosed bool

			reg := NewRegistry()
			Secrets.MustRegister(reg, "lc-sec", StrategyMeta{}, func(context.Context, spi.RawConfig, spisecrets.BuildOptions) (spisecrets.SecretStore, error) {
				sec = &lifecycleSecretsStub{}
				return sec, nil
			})
			Storage.MustRegister(reg, "lc-st", StrategyMeta{}, lifecycleOpsStorageStub{
				check: func(store spisecrets.SecretStore) {
					st := store.(*lifecycleSecretsStub)
					sawStarted = st.started
					sawNotClosed = !st.closed
				},
			})

			app := NewApp(reg)
			app.SetOutput(io.Discard, io.Discard)
			cfg := &Config{
				Version: 1,
				Roles:   []string{"gateway"},
				Strategies: StrategiesConfig{
					Storage: StrategySpec{Provider: "lc-st"},
					Secrets: StrategySpec{Provider: "lc-sec"},
				},
			}
			var err error
			if op == "migrate" {
				err = app.MigrateConfig(t.Context(), cfg)
			} else {
				err = app.RotateOutboxEpoch(t.Context(), cfg, true, io.Discard)
			}
			if err != nil {
				t.Fatalf("%s failed: %v", op, err)
			}
			if sec == nil || !sawStarted || !sawNotClosed || !sec.closed {
				t.Fatalf("unexpected secrets lifecycle: sec=%+v sawStarted=%v sawNotClosed=%v", sec, sawStarted, sawNotClosed)
			}
		})
	}
}
