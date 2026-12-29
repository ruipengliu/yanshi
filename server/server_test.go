package server_test

import (
	"context"
	"errors"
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

func TestYAMLv2StrictDecodingAndEnvExpansion(t *testing.T) {
	reg := newTestRegistry()

	// Missing version must fail closed.
	if _, err := server.LoadConfigBytes([]byte("profile: local\n"), "", nil, reg); err == nil {
		t.Fatal("expected missing version to fail")
	}

	// Unknown field must fail closed without leaking values.
	if _, err := server.LoadConfigBytes([]byte("version: 2\nunknown_secret_key: super-secret\n"), "", nil, reg); err == nil {
		t.Fatal("expected unknown field to fail")
	} else if strings.Contains(err.Error(), "super-secret") {
		t.Fatalf("error leaked secret value: %v", err)
	}

	// Unset env var inside strategy config must fail closed on Decode.
	rawYAML := []byte(`
version: 2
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
version: 2
profile: local
runtime:
  addr: "${YANSHI_TEST_ADDR}"
  peer_advertise: "http://127.0.0.1:7070/$$literal"
`), "", nil, reg)
	if err != nil {
		t.Fatalf("expected valid env expansion, got %v", err)
	}
	if cfg.Runtime.Addr != "127.0.0.1:9090" || cfg.Runtime.PeerAdvertise != "http://127.0.0.1:7070/$literal" {
		t.Fatalf("unexpected expanded values: addr=%q peer=%q", cfg.Runtime.Addr, cfg.Runtime.PeerAdvertise)
	}
}

func TestCompanyCloudCustomProfilePassesSemanticPreflight(t *testing.T) {
	reg := newTestRegistry()

	// Simulate an external company-cloud Go module registering non-PG, non-S3,
	// custom SSO, custom KMS, custom Sandbox, custom Moderation, and custom ConfigSource.
	reg.MustRegisterConfigSource("company-cfg", func(_ context.Context, _ spi.RawConfig) (spiconfig.ByteSource, error) {
		return nil, nil
	})
	reg.MustRegisterStrategy(server.DomainStorage, server.StrategyMeta{
		Name: "company-tidb",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true, SupportsSharding: true}, nil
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
		Name: "company-oss",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true, EncryptedTransit: true}, nil
		},
	})
	reg.MustRegisterStrategy(server.DomainAuth, server.StrategyMeta{
		Name: "company-sso",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Authenticated: true}, nil
		},
	})
	reg.MustRegisterStrategy(server.DomainKMS, server.StrategyMeta{
		Name: "company-kms",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{ControlledKeys: true}, nil
		},
	})
	reg.MustRegisterStrategy(server.DomainSandbox, server.StrategyMeta{
		Name: "company-fc",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{IsolatedSandbox: true}, nil
		},
	})
	reg.MustRegisterStrategy(server.DomainModeration, server.StrategyMeta{
		Name: "company-mod",
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Moderated: true}, nil
		},
	})

	var profileChecked atomic.Bool
	reg.MustRegisterProfile(server.Profile{
		Name: "company-cloud",
		Defaults: server.Config{
			Version:    server.SchemaVersion,
			Profile:    "company-cloud",
			Production: server.BoolPtr(true),
			Roles:      []string{"gateway", "worker"},
			Runtime: server.RuntimeConfig{
				Addr:     "0.0.0.0:8080",
				PeerAddr: "off",
			},
			Sources: server.SourcesConfig{
				DefaultProvider: "company-cfg",
			},
			Strategies: server.StrategiesConfig{
				Storage:    server.StrategySpec{Provider: "company-tidb", Config: server.RawYAMLFromValue(map[string]string{"cluster": "prod-cn-east"})},
				Blob:       server.StrategySpec{Provider: "company-oss"},
				Auth:       server.StrategySpec{Provider: "company-sso"},
				KMS:        server.StrategySpec{Provider: "company-kms"},
				Sandbox:    server.StrategySpec{Provider: "company-fc"},
				Moderation: server.StrategySpec{Provider: "company-mod"},
			},
		},
		Validate: func(cfg *server.Config, _ server.ResolvedCapabilities) error {
			profileChecked.Store(true)
			if cfg.Strategies.KMS.Provider != "company-kms" {
				return errors.New("company-cloud profile mandates company-kms")
			}
			return nil
		},
	})

	cfg, err := server.LoadConfigBytes([]byte("version: 2\nprofile: company-cloud\n"), "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes(company-cloud) failed: %v", err)
	}
	caps, err := server.Preflight(cfg, reg)
	if err != nil {
		t.Fatalf("company-cloud preflight failed: %v", err)
	}
	if !profileChecked.Load() {
		t.Fatal("expected Profile.Validate to run")
	}
	if !caps.For(server.DomainStorage).Durable || !caps.For(server.DomainAuth).Authenticated {
		t.Fatalf("unexpected resolved capabilities: %+v", caps)
	}

	// Overriding KMS to dev-ephemeral must be rejected by both kernel and profile preflight.
	badCfg, err := server.LoadConfigBytes([]byte(`
version: 2
profile: company-cloud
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

	// Happy path: Start in order, ReadyAll succeeds, Close in LIFO order.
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

	// Rollback on failure: b fails to start => a is closed automatically.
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
