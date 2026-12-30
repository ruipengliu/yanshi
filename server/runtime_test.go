package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/spi"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
	spikms "github.com/ruipengliu/yanshi/spi/kms"
	spinotify "github.com/ruipengliu/yanshi/spi/notify"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spisandbox "github.com/ruipengliu/yanshi/spi/sandbox"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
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
				Storage:    StrategySpec{Provider: "memory"},
				Blob:       StrategySpec{Provider: "fs"},
				Sandbox:    StrategySpec{Provider: "none"},
				Auth:       StrategySpec{Provider: "none"},
				KMS:        StrategySpec{Provider: "dev-ephemeral"},
				Secrets:    StrategySpec{Provider: "dev"},
				Moderation: StrategySpec{Provider: "none"},
				Disclosure: StrategySpec{Provider: "none"},
				Relay:      StrategySpec{Provider: "deny-all"},
				RateLimit:  StrategySpec{Provider: "memory"},
				Admission:  StrategySpec{Provider: "queue"},
				Model:      StrategySpec{Provider: "builtin"},
				Notify: NotifyConfig{
					Pusher: StrategySpec{Provider: "log"},
					Waker:  StrategySpec{Provider: "none"},
				},
				Observability: ObservabilityConfig{
					Logging: StrategySpec{Provider: "slog-text"},
					Tracing: StrategySpec{Provider: "noop"},
					Metrics: StrategySpec{Provider: "prometheus-http"},
				},
			},
		},
	})
	reg.MustRegisterStorage("memory", StrategyMeta{}, storagetest.NewFakeProvider())
	reg.MustRegisterBlob("fs", StrategyMeta{}, func(context.Context, spi.RawConfig, spiblob.BuildOptions) (spiblob.Store, error) {
		return &stubBlobStore{}, nil
	})
	reg.MustRegisterSandbox("none", StrategyMeta{}, func(context.Context, spi.RawConfig, spisandbox.BuildOptions) (spisandbox.Provider, error) {
		return nil, nil
	})
	reg.MustRegisterKMS("dev-ephemeral", StrategyMeta{}, func(context.Context, spi.RawConfig, spikms.BuildOptions) (spikms.KeyManager, error) {
		return nil, nil
	})
	reg.MustRegisterSecrets("dev", StrategyMeta{}, func(context.Context, spi.RawConfig, spisecrets.BuildOptions) (spisecrets.SecretStore, error) {
		return stubSecretsStore{}, nil
	})
	reg.MustRegisterModeration("none", StrategyMeta{}, func(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.Moderator, error) {
		return nil, nil
	})
	reg.MustRegisterDisclosure("none", StrategyMeta{}, func(context.Context, spi.RawConfig, spipolicy.BuildOptions) ([]spipolicy.DisclosureHook, error) {
		return nil, nil
	})
	reg.MustRegisterRelay("deny-all", StrategyMeta{}, func(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.RelayPolicy, error) {
		return nil, nil
	})
	reg.MustRegisterRateLimit("memory", StrategyMeta{}, func(context.Context, spi.RawConfig, spiratelimit.BuildOptions) (spiratelimit.Limiter, error) {
		return stubRateLimiter{}, nil
	})
	reg.MustRegisterNotifyPusher("log", StrategyMeta{}, func(context.Context, spi.RawConfig, spinotify.BuildOptions) (spinotify.Pusher, error) {
		return nil, nil
	})
	reg.MustRegisterNotifyWaker("none", StrategyMeta{}, func(context.Context, spi.RawConfig, spinotify.BuildOptions) (spinotify.DeviceWaker, error) {
		return nil, nil
	})
	reg.MustRegisterLogging("slog-text", StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, out io.Writer) (slog.Handler, error) {
		if out == nil {
			out = io.Discard
		}
		return slog.NewTextHandler(out, nil), nil
	})
	reg.MustRegisterTracing("noop", StrategyMeta{}, func(context.Context, spi.RawConfig, spiobs.TracingOptions) (spiobs.SpanExporter, error) {
		return nil, nil
	})
	reg.MustRegisterMetrics("prometheus-http", StrategyMeta{}, func(context.Context, spi.RawConfig, spiobs.MetricsOptions) (spiobs.MetricsExporter, error) {
		return nil, nil
	})
	for _, pair := range []struct {
		d    Domain
		name string
	}{
		{DomainAuth, "none"},
		{DomainAdmission, "queue"},
		{DomainModel, "builtin"},
	} {
		reg.MustRegisterStrategy(pair.d, StrategyMeta{Name: pair.name})
	}
	return reg
}

func TestInitGeneratesValidYAMLv2Workspace(t *testing.T) {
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
	// Fail-closed overwrite refusal without -force.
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
			"acme.yaml": []byte("name: acme\nidentity_domain: corp-a\nconsents: [contact_sync]\nquota:\n  monthly: 100\n"),
		},
	})
	pricingSrc := newChannelByteSource(spiconfig.DocumentSnapshot{
		Single: []byte("currency: CNY\nmodels:\n  openai/gpt-4o:\n    input: 2.0\n    output: 4.0\n"),
	})
	providersSrc := newChannelByteSource(spiconfig.DocumentSnapshot{
		Single: []byte("providers:\n  - name: custom1\n    base_url: https://llm1.example.com/v1\n"),
	})

	cs := &catalogSources{
		targets:       targetsSrc,
		businessLines: blSrc,
		pricing:       pricingSrc,
		providers:     providersSrc,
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
	tenantPol := newDynamicTenantPolicies(false, lines)
	clientAccess, err := auth.NewClientAccess(lines)
	if err != nil {
		t.Fatal(err)
	}
	providers, err := cs.loadProviders(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pricingRaw, hasPricing, err := cs.loadPricingBytes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	prices, limits, err := loadPricingFromBytes(pricingRaw, hasPricing, lines, targetsReg, nil, providers)
	if err != nil {
		t.Fatal(err)
	}
	meter := &usage.Meter{Store: usage.NewMem(), Prices: prices}
	quotas := &usage.Quotas{Store: usage.NewMem(), Limits: limits}
	gw := providers.Gateway(slog.New(slog.NewTextHandler(io.Discard, nil)), cli.DefaultModelLimits, nil, nil)

	beforeErrs := readReloadErrors(t)
	var wg sync.WaitGroup
	targetDone := make(chan struct{}, 2)
	blDone := make(chan struct{}, 2)
	pricingDone := make(chan struct{}, 2)
	provDone := make(chan struct{}, 2)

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
		nil,
		func(doc spiconfig.DocumentSnapshot) error {
			nextLines, err := decodeBusinessLinesSnapshot(doc)
			if err != nil {
				return err
			}
			if err := clientAccess.Reload(nextLines); err != nil {
				return err
			}
			tenantPol.Update(nextLines)
			quotas.SetLimits(extractQuotaLimits(nextLines))
			blDone <- struct{}{}
			return nil
		},
		func(doc spiconfig.DocumentSnapshot) error {
			nextPrices, _, err := loadPricingFromBytes(doc.Single, true, lines, targetsReg, nil, providers)
			if err != nil {
				return err
			}
			meter.SetPrices(nextPrices)
			pricingDone <- struct{}{}
			return nil
		},
		func(doc spiconfig.DocumentSnapshot) error {
			nextProv, err := cli.ParseProviders(doc.Single)
			if err != nil {
				return err
			}
			nextGW := nextProv.Gateway(slog.New(slog.NewTextHandler(io.Discard, nil)), cli.DefaultModelLimits, nil, nil)
			gw.Swap(nextGW)
			provDone <- struct{}{}
			return nil
		},
		nil,
	)

	// Push malformed updates first -> must fail closed and retain v1 state.
	targetsSrc.Push(spiconfig.DocumentSnapshot{Entries: map[string][]byte{"bad.yaml": []byte("not: [valid")}})
	blSrc.Push(spiconfig.DocumentSnapshot{Entries: map[string][]byte{"bad.yaml": []byte("name: bad\nidentity_domain: \" has space \"\n")}})
	pricingSrc.Push(spiconfig.DocumentSnapshot{Single: []byte("models:\n  openai/gpt-4o:\n    input: -5\n")})
	providersSrc.Push(spiconfig.DocumentSnapshot{Single: []byte("providers: [invalid")})

	// Push valid updates -> must swap atomically.
	targetsSrc.Push(spiconfig.DocumentSnapshot{Entries: map[string][]byte{
		"agent.yaml": []byte("business_line: acme\nid: agent\nversion: v2\ndefault: true\ndecider:\n  url: https://example.com/v2\n"),
	}})
	blSrc.Push(spiconfig.DocumentSnapshot{Entries: map[string][]byte{
		"acme.yaml": []byte("name: acme\nidentity_domain: corp-b\nconsents: [audio_call]\nquota:\n  monthly: 500\n"),
	}})
	pricingSrc.Push(spiconfig.DocumentSnapshot{Single: []byte("currency: CNY\nmodels:\n  openai/gpt-4o:\n    input: 10.0\n    output: 20.0\n")})
	providersSrc.Push(spiconfig.DocumentSnapshot{Single: []byte("providers:\n  - name: custom2\n    base_url: https://llm2.example.com/v1\n")})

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
	waitCh(pricingDone, "pricing")
	waitCh(provDone, "providers")

	cancel()
	wg.Wait()

	// All 4 rejected updates must have incremented ReleaseReloadErrors.
	if after := readReloadErrors(t); after < beforeErrs+4 {
		t.Fatalf("ReleaseReloadErrors = %v, want >= %v", after, beforeErrs+4)
	}
	// Targets: v2 default, v1 retired preserved.
	if v, err := targetsReg.DefaultVersion("acme", "agent"); err != nil || v != "v2" {
		t.Fatalf("targets DefaultVersion = (%q, %v), want v2", v, err)
	}
	if old, err := targetsReg.Resolve("acme", "agent", "v1"); err != nil || !old.Retired {
		t.Fatalf("expected v1 preserved as retired, got (%+v, %v)", old, err)
	}
	// BusinessLines: identity domain & consents updated atomically.
	if d, ok := tenantPol.IdentityDomain("acme"); !ok || d != "corp-b" {
		t.Fatalf("IdentityDomain = (%q, %v), want (corp-b, true)", d, ok)
	}
	if !tenantPol.ConsentEnabled("acme", consent.Kind("audio_call")) || tenantPol.ConsentEnabled("acme", consent.Kind("contact_sync")) {
		t.Fatal("ConsentEnabled did not reflect reloaded businesslines")
	}
	// Pricing: Meter now uses 10.0 input rate (1 token => 10 micros).
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	meter.Model(context.Background(), usage.Scope{SessionID: "s1", BusinessLine: "acme", EndUser: "u1"}, "u-reload-1", "agent@v2", "openai/gpt-4o", &v2.Usage{InputTokens: 1}, now)
	if spent, err := meter.Store.Spent(context.Background(), "acme", "u1", now, now.Add(time.Hour)); err != nil || spent != 10 {
		t.Fatalf("reloaded ModelCost spent = (%d, %v), want 10", spent, err)
	}
	// Providers: Gateway swapped to custom2 (custom1 no longer registered).
	if _, err := gw.Generate(context.Background(), &model.Request{Model: "custom1/m"}, nil); err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("expected custom1 removed after providers swap, got %v", err)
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
	mgr.RegisterReadiness("cloud-dep", func(context.Context) error { return readyErr })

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
}

func TestScaleClusterLimitAndHelpers(t *testing.T) {
	if got := scaleClusterLimit(0, 10, 3); got != 4 {
		t.Fatalf("scaleClusterLimit(0,10,3) = %d, want 4", got)
	}
	if got := scaleClusterLimit(7, 10, 3); got != 7 {
		t.Fatalf("scaleClusterLimit(7,10,3) = %d, want 7", got)
	}
	if got := httpShutdownTimeout(2 * time.Second); got != 5*time.Second {
		t.Fatalf("httpShutdownTimeout(2s) = %v, want 5s", got)
	}
	if got := httpShutdownTimeout(30 * time.Second); got != 30*time.Second {
		t.Fatalf("httpShutdownTimeout(30s) = %v, want 30s", got)
	}
	_ = clock.Real{}
}
