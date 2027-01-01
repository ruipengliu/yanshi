package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/server/builtins"
	"github.com/ruipengliu/yanshi/spi"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
)

func newTestRegistry() *server.Registry {
	reg := server.NewRegistry()
	builtins.RegisterAll(reg)
	return reg
}

func TestZeroConfigActivatesLocalProfile(t *testing.T) {
	reg := newTestRegistry()
	cfg, err := server.LoadConfigBytes(nil, "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes(nil) failed: %v", err)
	}
	if cfg.Profile != "local" || cfg.IsProduction() {
		t.Fatalf("unexpected default config: profile=%q prod=%v", cfg.Profile, cfg.IsProduction())
	}
	if cfg.Strategies.Storage.Provider != "memory" || cfg.Strategies.Auth.Provider != "none" {
		t.Fatalf("unexpected local strategies: storage=%q auth=%q", cfg.Strategies.Storage.Provider, cfg.Strategies.Auth.Provider)
	}
	if _, err := server.Preflight(cfg, reg); err != nil {
		t.Fatalf("local preflight failed: %v", err)
	}
}

func TestYAMLv1StrictDecodingAndEnvExpansion(t *testing.T) {
	reg := newTestRegistry()

	// Missing version must fail closed.
	if _, err := server.LoadConfigBytes([]byte("profile: local\n"), "", nil, reg); err == nil {
		t.Fatal("expected missing version to fail")
	}

	// Unknown field must fail closed without leaking values.
	if _, err := server.LoadConfigBytes([]byte("version: 1\nunknown_secret_key: super-secret\n"), "", nil, reg); err == nil {
		t.Fatal("expected unknown field to fail")
	} else if strings.Contains(err.Error(), "super-secret") {
		t.Fatalf("error leaked secret value: %v", err)
	}

	// Unset env var inside strategy config must fail closed on Decode.
	rawYAML := []byte(`
version: 1
profile: local
strategies:
  blob:
    provider: fs
    config:
      dir: "${YANSHI_TEST_UNSET_BLOB_DIR}"
`)
	cfg, err := server.LoadConfigBytes(rawYAML, "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes failed: %v", err)
	}
	if _, err := server.Preflight(cfg, reg); err == nil || !strings.Contains(err.Error(), "YANSHI_TEST_UNSET_BLOB_DIR") {
		t.Fatalf("expected unset env var failure, got %v", err)
	}

	// Escaped $$ yields literal $.
	t.Setenv("YANSHI_TEST_ADDR", "127.0.0.1:9090")
	cfg, err = server.LoadConfigBytes([]byte(`
version: 1
profile: local
runtime:
  addr: "${YANSHI_TEST_ADDR}"
  metrics_addr: "127.0.0.1:7070"
strategies:
  blob:
    provider: fs
    config:
      dir: "/tmp/$$literal"
`), "", nil, reg)
	if err != nil {
		t.Fatalf("expected valid env expansion, got %v", err)
	}
	if cfg.Runtime.Addr != "127.0.0.1:9090" {
		t.Fatalf("unexpected expanded addr: %q", cfg.Runtime.Addr)
	}
	var blobCfg builtins.FSBlobConfig
	if err := cfg.Strategies.Blob.Config.AsRawConfig().Decode(&blobCfg); err != nil || blobCfg.Dir != "/tmp/$literal" {
		t.Fatalf("unexpected expanded blob dir: %q err=%v", blobCfg.Dir, err)
	}
}

func TestCustomProfilePassesSemanticPreflight(t *testing.T) {
	reg := newTestRegistry()

	reg.MustRegisterConfigSource("custom-cfg", func(_ context.Context, _ spi.RawConfig) (spiconfig.ByteSource, error) {
		return nil, nil
	})
	reg.MustRegisterStrategy(server.DomainStorage, server.StrategyMeta{
		Name: "custom-db",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true}, nil
		},
		Validate: func(raw spi.RawConfig, prod spi.ProductionMode) error {
			var cfg struct {
				Cluster string `yaml:"cluster"`
			}
			if err := raw.Decode(&cfg); err != nil {
				return err
			}
			if prod && cfg.Cluster == "" {
				return errors.New("cluster is required in production")
			}
			return nil
		},
	})
	reg.MustRegisterStrategy(server.DomainBlob, server.StrategyMeta{
		Name: "custom-oss",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true, EncryptedTransit: true}, nil
		},
	})
	reg.MustRegisterStrategy(server.DomainAuth, server.StrategyMeta{
		Name: "custom-sso",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Authenticated: true}, nil
		},
	})
	reg.MustRegisterStrategy(server.DomainKMS, server.StrategyMeta{
		Name: "custom-kms",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{ControlledKeys: true}, nil
		},
	})

	var profileChecked atomic.Bool
	reg.MustRegisterProfile(server.Profile{
		Name: "prod-custom",
		Defaults: server.Config{
			Version:    server.SchemaVersion,
			Profile:    "prod-custom",
			Production: server.BoolPtr(true),
			Roles:      []string{"gateway", "worker"},
			Runtime: server.RuntimeConfig{
				Addr: "0.0.0.0:8080",
			},
			Sources: server.SourcesConfig{
				DefaultProvider: "custom-cfg",
			},
			Strategies: server.StrategiesConfig{
				Storage: server.StrategySpec{Provider: "custom-db", Config: server.RawYAMLFromValue(map[string]string{"cluster": "prod-1"})},
				Blob:    server.StrategySpec{Provider: "custom-oss"},
				Auth:    server.StrategySpec{Provider: "custom-sso"},
				KMS:     server.StrategySpec{Provider: "custom-kms"},
			},
		},
		Validate: func(cfg *server.Config, _ server.ResolvedCapabilities) error {
			profileChecked.Store(true)
			if cfg.Strategies.KMS.Provider != "custom-kms" {
				return errors.New("prod-custom profile mandates custom-kms")
			}
			return nil
		},
	})

	cfg, err := server.LoadConfigBytes([]byte("version: 1\nprofile: prod-custom\n"), "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes failed: %v", err)
	}
	caps, err := server.Preflight(cfg, reg)
	if err != nil {
		t.Fatalf("preflight failed: %v", err)
	}
	if !profileChecked.Load() {
		t.Fatal("expected Profile.Validate to run")
	}
	if !caps.For(server.DomainStorage).Durable || !caps.For(server.DomainAuth).Authenticated {
		t.Fatalf("unexpected resolved capabilities: %+v", caps)
	}

	// Overriding KMS to dev-ephemeral must be rejected by preflight.
	badCfg, err := server.LoadConfigBytes([]byte(`
version: 1
profile: prod-custom
strategies:
  kms:
    provider: dev-ephemeral
`), "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes failed: %v", err)
	}
	if _, err := server.Preflight(badCfg, reg); err == nil {
		t.Fatal("expected production preflight to reject non-controlled KMS")
	}
}

func TestLifecycleManagerOrderAndRollback(t *testing.T) {
	var events []string
	type step struct {
		name    string
		fail    bool
		unready bool
	}
	makeComp := func(s step) spi.Lifecycle {
		return testLifecycle{
			onStart: func() error {
				events = append(events, "start:"+s.name)
				if s.fail {
					return errors.New("start failed")
				}
				return nil
			},
			onReady: func() error {
				if s.unready {
					return errors.New("not ready")
				}
				return nil
			},
			onClose: func() error {
				events = append(events, "close:"+s.name)
				return nil
			},
		}
	}

	mgr := &server.LifecycleManager{}
	mgr.Register("a", makeComp(step{name: "a"}))
	mgr.Register("b", makeComp(step{name: "b"}))
	if err := mgr.StartAll(context.Background()); err != nil {
		t.Fatalf("StartAll failed: %v", err)
	}
	if err := mgr.ReadyAll(context.Background()); err != nil {
		t.Fatalf("ReadyAll failed: %v", err)
	}
	if err := mgr.CloseAll(context.Background()); err != nil {
		t.Fatalf("CloseAll failed: %v", err)
	}
	want := "start:a,start:b,close:b,close:a"
	if got := strings.Join(events, ","); got != want {
		t.Fatalf("lifecycle order = %q, want %q", got, want)
	}

	events = nil
	mgr2 := &server.LifecycleManager{}
	mgr2.Register("a", makeComp(step{name: "a"}))
	mgr2.Register("b", makeComp(step{name: "b", fail: true}))
	if err := mgr2.StartAll(context.Background()); err == nil {
		t.Fatal("expected StartAll error")
	}
	if got := strings.Join(events, ","); got != "start:a,start:b,close:a" {
		t.Fatalf("rollback order = %q", got)
	}
}

type testLifecycle struct {
	onStart func() error
	onReady func() error
	onClose func() error
}

func (l testLifecycle) Start(context.Context) error { return l.onStart() }
func (l testLifecycle) Ready(context.Context) error { return l.onReady() }
func (l testLifecycle) Close(context.Context) error { return l.onClose() }

func TestFileByteSourceLoadAndPollWatch(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sample.yaml")
	if err := os.WriteFile(path, []byte("v: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	src, err := builtins.FileSourceFactory(context.Background(), server.RawYAMLFromValue(builtins.FileSourceConfig{
		Path:         path,
		Watch:        "poll",
		PollInterval: "20ms",
	}).AsRawConfig())
	if err != nil {
		t.Fatalf("FileSourceFactory failed: %v", err)
	}
	initial, err := src.Load(context.Background())
	if err != nil || string(initial.Single) != "v: 1\n" {
		t.Fatalf("Load = (%q, %v)", string(initial.Single), err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	gotCh := make(chan string, 1)
	go func() {
		_ = src.Watch(ctx, func(doc spiconfig.DocumentSnapshot) error {
			gotCh <- string(doc.Single)
			return nil
		})
	}()
	time.Sleep(30 * time.Millisecond)
	if err := os.WriteFile(path, []byte("v: 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-gotCh:
		if got != "v: 2\n" {
			t.Fatalf("watched content = %q, want v: 2", got)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for file watch update")
	}
}

func TestAppVersionAndHealthcheck(t *testing.T) {
	reg := newTestRegistry()
	app := server.NewApp(reg)
	app.SetBinaryName("acme-yanshi")
	var out, errBuf bytes.Buffer
	app.SetOutput(&out, &errBuf)

	if err := app.Run(t.Context(), []string{"version", "-json"}); err != nil {
		t.Fatalf("version -json failed: %v", err)
	}
	var meta map[string]string
	if err := json.Unmarshal(out.Bytes(), &meta); err != nil {
		t.Fatalf("unmarshal version json: %v", err)
	}
	if meta["binary"] != "acme-yanshi" || meta["version"] == "" || meta["go"] == "" {
		t.Fatalf("unexpected version metadata: %+v", meta)
	}

	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/readyz", http.StatusFound)
			return
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()

	if err := app.Run(t.Context(), []string{"healthcheck", "-url", srv.URL + "/readyz", "-timeout", "2s"}); err != nil {
		t.Fatalf("healthcheck 200 failed: %v", err)
	}
	status = http.StatusServiceUnavailable
	if err := app.Run(t.Context(), []string{"healthcheck", "-url", srv.URL + "/readyz"}); err == nil {
		t.Fatal("expected healthcheck to fail on 503")
	}
	if err := app.Run(t.Context(), []string{"healthcheck", "-url", srv.URL + "/redirect"}); err == nil {
		t.Fatal("expected healthcheck to reject redirect fail-closed")
	}
	if code := server.ExitCode(app, app.Run(t.Context(), []string{"version", "extra"})); code != 2 {
		t.Fatalf("invalid-flag exit code = %d, want 2", code)
	}
}
