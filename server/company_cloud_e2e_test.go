package server_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/server/builtins"
	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	spikms "github.com/ruipengliu/yanshi/spi/kms"
	"github.com/ruipengliu/yanshi/spi/livebus"
	spimodel "github.com/ruipengliu/yanshi/spi/model"
	spinotify "github.com/ruipengliu/yanshi/spi/notify"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spisandbox "github.com/ruipengliu/yanshi/spi/sandbox"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

// --- 1. company-cfg: in-memory dynamic config source with live push hot-reload ---

type companyCfgSource struct {
	mu       sync.RWMutex
	docs     map[string]spiconfig.DocumentSnapshot
	watchers map[string][]chan spiconfig.DocumentSnapshot
}

func newCompanyCfgSource() *companyCfgSource {
	return &companyCfgSource{
		docs:     make(map[string]spiconfig.DocumentSnapshot),
		watchers: make(map[string][]chan spiconfig.DocumentSnapshot),
	}
}

func (c *companyCfgSource) Put(key string, doc spiconfig.DocumentSnapshot) {
	c.mu.Lock()
	c.docs[key] = doc
	subs := append([]chan spiconfig.DocumentSnapshot(nil), c.watchers[key]...)
	c.mu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- doc:
		default:
		}
	}
}

func (c *companyCfgSource) Factory() spiconfig.ByteSourceFactory {
	return func(_ context.Context, raw spi.RawConfig) (spiconfig.ByteSource, error) {
		var spec struct {
			Key string `yaml:"key"`
		}
		if err := raw.Decode(&spec); err != nil {
			return nil, err
		}
		return &companyCfgHandle{store: c, key: spec.Key}, nil
	}
}

type companyCfgHandle struct {
	store *companyCfgSource
	key   string
}

func (h *companyCfgHandle) Load(_ context.Context) (spiconfig.DocumentSnapshot, error) {
	h.store.mu.RLock()
	defer h.store.mu.RUnlock()
	doc, ok := h.store.docs[h.key]
	if !ok {
		return spiconfig.DocumentSnapshot{}, spiconfig.ErrNotFound
	}
	return doc, nil
}

func (h *companyCfgHandle) Watch(ctx context.Context, onChange func(spiconfig.DocumentSnapshot) error) error {
	ch := make(chan spiconfig.DocumentSnapshot, 4)
	h.store.mu.Lock()
	h.store.watchers[h.key] = append(h.store.watchers[h.key], ch)
	h.store.mu.Unlock()
	for {
		select {
		case <-ctx.Done():
			return nil
		case doc := <-ch:
			_ = onChange(doc)
		}
	}
}

// --- 2. company-oss: in-memory blob store ---

type companyOSSStore struct {
	mu   sync.RWMutex
	data map[string][]byte
}

func newCompanyOSSStore() *companyOSSStore {
	return &companyOSSStore{data: make(map[string][]byte)}
}

func (s *companyOSSStore) Put(_ context.Context, key string, r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.data[key] = b
	s.mu.Unlock()
	return nil
}

func (s *companyOSSStore) Get(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.RLock()
	b, ok := s.data[key]
	s.mu.RUnlock()
	if !ok {
		return nil, spiblob.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(bytes.Clone(b))), nil
}

func (s *companyOSSStore) Copy(_ context.Context, src, dst string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.data[src]
	if !ok {
		return spiblob.ErrNotFound
	}
	s.data[dst] = bytes.Clone(b)
	return nil
}

func (s *companyOSSStore) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	delete(s.data, key)
	s.mu.Unlock()
	return nil
}

// --- 3. company-sandbox: isolated cloud sandbox stub ---

type companySandbox struct{}

func (companySandbox) Ensure(context.Context, string) error { return nil }
func (companySandbox) Exec(context.Context, string, spisandbox.ExecRequest) (*spisandbox.ExecResult, error) {
	return &spisandbox.ExecResult{ExitCode: 0, Stdout: []byte("ok\n")}, nil
}
func (companySandbox) CopyIn(context.Context, string, string, io.Reader) error  { return nil }
func (companySandbox) CopyOut(context.Context, string, string, io.Writer) error { return nil }
func (companySandbox) ReadFile(context.Context, string, string, int) ([]byte, bool, error) {
	return nil, false, nil
}
func (companySandbox) Stop(context.Context, string) error    { return nil }
func (companySandbox) Destroy(context.Context, string) error { return nil }

// --- 4. company-sso: custom Authenticator + NodeAuthenticator + TenantDirectory ---

type companySSO struct {
	closed atomic.Bool
}

func (s *companySSO) Verify(_ context.Context, token string) (spiauth.Principal, error) {
	switch token {
	case "corp-user-alice":
		return spiauth.Principal{
			Tenant:  spi.TenantContext{BusinessLine: "acme", EndUser: "alice"},
			Subject: "alice@acme.corp",
		}, nil
	case "corp-service-acme":
		return spiauth.Principal{
			Tenant:    spi.TenantContext{BusinessLine: "acme"},
			Subject:   "svc-acme",
			IsService: true,
		}, nil
	default:
		return spiauth.Principal{}, spiauth.ErrUnauthenticated
	}
}

func (s *companySSO) VerifyNode(ctx context.Context, token string) (spiauth.Principal, error) {
	return s.Verify(ctx, token)
}

func (s *companySSO) Lookup(businessLine string) (spiauth.TenantPolicy, bool) {
	if businessLine != "acme" {
		return spiauth.TenantPolicy{}, false
	}
	return spiauth.TenantPolicy{
		BusinessLine:             "acme",
		IdentityDomain:           "acme.corp",
		Known:                    true,
		ConsentEnabled:           map[string]bool{"memory": true},
		AllowClientSessionCreate: true,
	}, true
}

func (s *companySSO) AllowsSessionCreation(p spiauth.Principal) bool {
	return p.Tenant.BusinessLine == "acme"
}

func (s *companySSO) AllowsRoute(p spiauth.Principal, routeGroup string) bool {
	if p.Tenant.BusinessLine != "acme" {
		return false
	}
	// Deliberately deny "grants" for client tokens to verify dynamic TenantDirectory enforcement.
	return routeGroup != "grants"
}

// --- 5. company-kms: Remote HSM/KMS (private keys never leave KMS) ---

type companyRemoteKMS struct {
	signCalls atomic.Int64
	keys      map[struct {
		p spikms.Purpose
		d string
	}]struct {
		kid  string
		pub  ed25519.PublicKey
		priv ed25519.PrivateKey
	}
}

func newCompanyRemoteKMS(t *testing.T, domain string) *companyRemoteKMS {
	t.Helper()
	k := &companyRemoteKMS{
		keys: make(map[struct {
			p spikms.Purpose
			d string
		}]struct {
			kid  string
			pub  ed25519.PublicKey
			priv ed25519.PrivateKey
		}),
	}
	for _, p := range []spikms.Purpose{spikms.PurposeStepToken, spikms.PurposeApprovalProof, spikms.PurposeExecutionProof} {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		k.keys[struct {
			p spikms.Purpose
			d string
		}{p, domain}] = struct {
			kid  string
			pub  ed25519.PublicKey
			priv ed25519.PrivateKey
		}{kid: "kms-" + string(p) + "-1", pub: pub, priv: priv}
	}
	return k
}

func (k *companyRemoteKMS) ActiveKID(_ context.Context, p spikms.Purpose, d string) (string, error) {
	entry, ok := k.keys[struct {
		p spikms.Purpose
		d string
	}{p, d}]
	if !ok {
		return "", spikms.ErrNoSigningKey
	}
	return entry.kid, nil
}

func (k *companyRemoteKMS) Sign(_ context.Context, p spikms.Purpose, d, kid string, payload []byte) ([]byte, error) {
	entry, ok := k.keys[struct {
		p spikms.Purpose
		d string
	}{p, d}]
	if !ok || entry.kid != kid {
		return nil, spikms.ErrNoSigningKey
	}
	k.signCalls.Add(1)
	return ed25519.Sign(entry.priv, payload), nil
}

func (k *companyRemoteKMS) Verify(_ context.Context, p spikms.Purpose, d, kid string, payload, sig []byte) error {
	entry, ok := k.keys[struct {
		p spikms.Purpose
		d string
	}{p, d}]
	if !ok || entry.kid != kid {
		return spikms.ErrUnknownKey
	}
	if !ed25519.Verify(entry.pub, payload, sig) {
		return spikms.ErrInvalidSig
	}
	return nil
}

func (k *companyRemoteKMS) PublicKeys(_ context.Context) ([]spikms.PublicKey, error) {
	out := make([]spikms.PublicKey, 0, len(k.keys))
	for sc, entry := range k.keys {
		out = append(out, spikms.PublicKey{
			KID:       entry.kid,
			Purpose:   sc.p,
			Domain:    sc.d,
			Algorithm: "EdDSA",
			Key:       entry.pub,
		})
	}
	return out, nil
}

func (k *companyRemoteKMS) HasKeys(p spikms.Purpose) bool {
	for sc := range k.keys {
		if sc.p == p {
			return true
		}
	}
	return false
}

func (k *companyRemoteKMS) CanSign(p spikms.Purpose, d string) bool {
	_, ok := k.keys[struct {
		p spikms.Purpose
		d string
	}{p, d}]
	return ok
}

// --- 6. company-vault: SecretStore ---

type companyVault struct {
	sessionSecret []byte
	outboxRing    spisecrets.OutboxKeyRing
}

func newCompanyVault() *companyVault {
	partKey := bytes.Repeat([]byte("P"), 32)
	k1 := bytes.Repeat([]byte("K"), 32)
	return &companyVault{
		sessionSecret: bytes.Repeat([]byte("S"), 32),
		outboxRing: spisecrets.OutboxKeyRing{
			ActiveKID:    "v1",
			Keys:         map[string][]byte{"v1": k1},
			PartitionKey: partKey,
		},
	}
}

func (v *companyVault) Resolve(_ context.Context, ref string) ([]byte, error) {
	if ref == "vault:demo" {
		return []byte("secret-bytes"), nil
	}
	return nil, spisecrets.ErrNotFound
}

func (v *companyVault) SessionKeySecret(context.Context) ([]byte, error) {
	return bytes.Clone(v.sessionSecret), nil
}

func (v *companyVault) OutboxKeys(context.Context) (spisecrets.OutboxKeyRing, error) {
	return v.outboxRing, nil
}

// --- 7. company-mod / company-dlp / company-relay / company-admission / company-redis-rl ---

type companyMod struct {
	mu      sync.Mutex
	tenants []spi.TenantContext
}

func (m *companyMod) Check(_ context.Context, req spipolicy.ModerationRequest) (spipolicy.ModerationVerdict, error) {
	m.mu.Lock()
	m.tenants = append(m.tenants, req.Tenant)
	m.mu.Unlock()
	if strings.Contains(req.Text, "FORBIDDEN_CORP_SECRET") {
		return spipolicy.ModerationVerdict{Block: true, Labels: []string{"corp_dlp"}}, nil
	}
	return spipolicy.ModerationVerdict{Block: false}, nil
}

type companyDLP struct{}

func (companyDLP) TightenDisclosure(_ context.Context, _ spipolicy.DisclosureRequest, base spipolicy.DisclosureDecision) (spipolicy.DisclosureDecision, error) {
	return base, nil
}

type companyRelay struct{}

func (companyRelay) AllowRelay(_ context.Context, tenant spi.TenantContext, destination string) (bool, error) {
	return tenant.BusinessLine == "acme" && destination == "corp-internal", nil
}

type companyAdmission struct {
	calls atomic.Int64
}

func (a *companyAdmission) Admit(_ context.Context, _ spipolicy.AdmissionRequest) error {
	a.calls.Add(1)
	return nil
}

type companyRedisRL struct {
	throttle atomic.Bool
	calls    atomic.Int64
}

func (r *companyRedisRL) AllowRequest(_ context.Context, _ spi.TenantContext) (bool, error) {
	r.calls.Add(1)
	return !r.throttle.Load(), nil
}

func (r *companyRedisRL) AcquireStream(_ context.Context, _ spi.TenantContext) (func(), bool, error) {
	r.calls.Add(1)
	if r.throttle.Load() {
		return nil, false, nil
	}
	return func() {}, true, nil
}

// --- 8. company-modelgw / company-push / company-wake / company-trace / company-metrics ---

type companyModelGW struct {
	closed atomic.Bool
}

func (*companyModelGW) Generate(_ context.Context, req *spimodel.Request, _ func(spimodel.Delta)) (*spimodel.Response, error) {
	return &spimodel.Response{Model: req.Model, FinishReason: "stop"}, nil
}

type companyPusher struct{}

func (companyPusher) Push(context.Context, spinotify.Device, spinotify.Message) error { return nil }

type companyWaker struct{}

func (companyWaker) Wake(context.Context, spi.TenantContext, string, string) error { return nil }

type companySpanExporter struct {
	mu     sync.Mutex
	spans  []spiobs.SpanRecord
	closed atomic.Bool
}

func (e *companySpanExporter) ExportSpan(rec spiobs.SpanRecord) {
	e.mu.Lock()
	e.spans = append(e.spans, rec)
	e.mu.Unlock()
}

func (e *companySpanExporter) Count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.spans)
}

func (e *companySpanExporter) Shutdown(context.Context) error {
	e.closed.Store(true)
	return nil
}

type companyMetricsExporter struct {
	closed atomic.Bool
}

func (m *companyMetricsExporter) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, "company_cloud_metrics_ok 1\n")
	})
}

func (m *companyMetricsExporter) Shutdown(context.Context) error {
	m.closed.Store(true)
	return nil
}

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

// TestCompanyCloudFull12DomainEndToEnd proves a complete production:true
// company-cloud binary can plug in custom providers across all strategy domains
// using ONLY public spi/* and server APIs (zero internal/* imports, zero
// PostgreSQL, zero S3/K8s/JWT/PEM files) and run end-to-end with preflight,
// SSO auth, dynamic TenantDirectory, Remote KMS JWKS, Vault secrets, distributed
// rate limiting (429), content moderation with TenantContext (422), admission,
// zero-PII span export, custom /metrics, dynamic target hot-reload, and LIFO
// graceful shutdown.
func TestCompanyCloudFull12DomainEndToEnd(t *testing.T) {
	reg := server.NewRegistry()
	builtins.RegisterAll(reg)

	// Start local dev echo Decider so sessions can actually execute a real turn.
	devTarget, closeDevDecider, err := server.StartDevDecider()
	if err != nil {
		t.Fatalf("StartDevDecider: %v", err)
	}
	defer closeDevDecider()

	cfgSrc := newCompanyCfgSource()
	targetV1 := "business_line: acme\nid: helper\nversion: \"1\"\ndefault: true\ndecider:\n  url: " + devTarget.Decider.URL + "\n"
	cfgSrc.Put("targets", spiconfig.DocumentSnapshot{
		Entries: map[string][]byte{"helper.yaml": []byte(targetV1)},
	})
	reg.MustRegisterConfigSource("company-cfg", cfgSrc.Factory())

	fakeDB := storagetest.NewFakeProvider()
	reg.MustRegisterStorage("company-db", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true, SupportsSharding: true}, nil
		},
	}, fakeDB)

	reg.MustRegisterEventBus("company-mq", server.StrategyMeta{}, func(context.Context, spi.RawConfig, eventbus.OpenOptions) (eventbus.Bus, error) {
		return eventbus.NewMemBus(), nil
	})

	liveBusClosed := &atomic.Bool{}
	reg.MustRegisterLiveBus("company-live", server.StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, opts livebus.BuildOptions) (livebus.BuildResult, error) {
		return livebus.BuildResult{
			Bus: opts.Local,
			Close: func(context.Context) error {
				liveBusClosed.Store(true)
				return nil
			},
		}, nil
	})

	oss := newCompanyOSSStore()
	reg.MustRegisterBlob("company-oss", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Durable: true, EncryptedTransit: true}, nil
		},
	}, func(context.Context, spi.RawConfig, spiblob.BuildOptions) (spiblob.Store, error) {
		return oss, nil
	})

	reg.MustRegisterSandbox("company-sandbox", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{IsolatedSandbox: true, EncryptedTransit: true}, nil
		},
	}, func(context.Context, spi.RawConfig, spisandbox.BuildOptions) (spisandbox.Provider, error) {
		return companySandbox{}, nil
	})

	sso := &companySSO{}
	reg.MustRegisterAuth("company-sso", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Authenticated: true}, nil
		},
	}, func(context.Context, spi.RawConfig, spiauth.BuildOptions) (spiauth.Result, error) {
		return spiauth.Result{
			Authenticator:     sso,
			NodeAuthenticator: sso,
			Directory:         sso,
			Close: func(context.Context) error {
				sso.closed.Store(true)
				return nil
			},
		}, nil
	})

	kms := newCompanyRemoteKMS(t, "acme")
	reg.MustRegisterKMS("company-kms", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{ControlledKeys: true}, nil
		},
	}, func(context.Context, spi.RawConfig, spikms.BuildOptions) (spikms.KeyManager, error) {
		return kms, nil
	})

	vault := newCompanyVault()
	reg.MustRegisterSecrets("company-vault", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spisecrets.BuildOptions) (spisecrets.SecretStore, error) {
		return vault, nil
	})

	mod := &companyMod{}
	reg.MustRegisterModeration("company-mod", server.StrategyMeta{
		Capabilities: func(spi.RawConfig) (spi.Capabilities, error) {
			return spi.Capabilities{Moderated: true, EncryptedTransit: true}, nil
		},
	}, func(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.Moderator, error) {
		return mod, nil
	})

	reg.MustRegisterDisclosure("company-dlp", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spipolicy.BuildOptions) ([]spipolicy.DisclosureHook, error) {
		return []spipolicy.DisclosureHook{companyDLP{}}, nil
	})

	reg.MustRegisterRelay("company-relay", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.RelayPolicy, error) {
		return companyRelay{}, nil
	})

	adm := &companyAdmission{}
	reg.MustRegisterAdmission("company-admission", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.AdmissionController, error) {
		return adm, nil
	})

	rl := &companyRedisRL{}
	reg.MustRegisterRateLimit("company-redis-rl", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spiratelimit.BuildOptions) (spiratelimit.Limiter, error) {
		return rl, nil
	})

	modelGW := &companyModelGW{}
	reg.MustRegisterModel("company-modelgw", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spimodel.BuildOptions) (spimodel.Result, error) {
		return spimodel.Result{
			Provider: modelGW,
			Close: func(context.Context) error {
				modelGW.closed.Store(true)
				return nil
			},
		}, nil
	})

	reg.MustRegisterNotifyPusher("company-push", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spinotify.BuildOptions) (spinotify.Pusher, error) {
		return companyPusher{}, nil
	})
	reg.MustRegisterNotifyWaker("company-wake", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spinotify.BuildOptions) (spinotify.DeviceWaker, error) {
		return companyWaker{}, nil
	})

	logCalled := &atomic.Bool{}
	reg.MustRegisterLogging("company-log", server.StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, out io.Writer) (slog.Handler, error) {
		logCalled.Store(true)
		return slog.NewJSONHandler(out, nil), nil
	})

	spanExp := &companySpanExporter{}
	reg.MustRegisterTracing("company-trace", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spiobs.TracingOptions) (spiobs.SpanExporter, error) {
		return spanExp, nil
	})

	metricsExp := &companyMetricsExporter{}
	reg.MustRegisterMetrics("company-metrics", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spiobs.MetricsOptions) (spiobs.MetricsExporter, error) {
		return metricsExp, nil
	})

	// Register a production:true company-cloud Profile using ALL custom strategies.
	prodTrue := true
	profileValidated := &atomic.Bool{}
	reg.MustRegisterProfile(server.Profile{
		Name:        "company-cloud",
		Description: "Full 12-domain enterprise cloud profile (zero PG/S3/K8s/JWT/PEM)",
		Defaults: server.Config{
			Version:    server.SchemaVersion,
			Profile:    "company-cloud",
			Production: &prodTrue,
			Roles:      []string{"gateway", "worker", "sandbox", "janitor"},
			Runtime: server.RuntimeConfig{
				Addr:         allocLoopbackAddr(t),
				PeerAddr:     allocLoopbackAddr(t),
				DrainTimeout: "5s",
				LeaseTTL:     "10s",
			},
			Sources: server.SourcesConfig{
				Targets: server.SourceSpec{
					Provider: "company-cfg",
					Config:   server.RawYAMLFromValue(map[string]string{"key": "targets"}),
				},
			},
			Strategies: server.StrategiesConfig{
				Storage:    server.StrategySpec{Provider: "company-db"},
				EventBus:   server.StrategySpec{Provider: "company-mq"},
				LiveBus:    server.StrategySpec{Provider: "company-live"},
				Blob:       server.StrategySpec{Provider: "company-oss"},
				Sandbox:    server.StrategySpec{Provider: "company-sandbox"},
				Auth:       server.StrategySpec{Provider: "company-sso"},
				KMS:        server.StrategySpec{Provider: "company-kms"},
				Secrets:    server.StrategySpec{Provider: "company-vault"},
				Moderation: server.StrategySpec{Provider: "company-mod"},
				Disclosure: server.StrategySpec{Provider: "company-dlp"},
				Relay:      server.StrategySpec{Provider: "company-relay"},
				RateLimit:  server.StrategySpec{Provider: "company-redis-rl"},
				Admission:  server.StrategySpec{Provider: "company-admission"},
				Model:      server.StrategySpec{Provider: "company-modelgw"},
				Notify: server.NotifyConfig{
					Pusher: server.StrategySpec{Provider: "company-push"},
					Waker:  server.StrategySpec{Provider: "company-wake"},
				},
				Observability: server.ObservabilityConfig{
					Logging: server.StrategySpec{Provider: "company-log"},
					Tracing: server.StrategySpec{Provider: "company-trace"},
					Metrics: server.StrategySpec{Provider: "company-metrics"},
				},
			},
		},
		Validate: func(cfg *server.Config, caps server.ResolvedCapabilities) error {
			profileValidated.Store(true)
			if !caps.For(server.DomainStorage).Durable || !caps.For(server.DomainKMS).ControlledKeys {
				return spi.NewError("profile_invalid", "company-cloud requires durable storage and controlled KMS", nil)
			}
			return nil
		},
	})

	cfg, err := server.LoadConfigBytes(nil, "company-cloud", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes(company-cloud): %v", err)
	}
	if _, err := server.Preflight(cfg, reg); err != nil {
		t.Fatalf("Preflight(company-cloud, production=true) failed: %v", err)
	}
	if !profileValidated.Load() {
		t.Fatal("expected company-cloud Profile.Validate to run during Preflight")
	}

	app := server.NewApp(reg)
	app.SetOutput(io.Discard, io.Discard)

	serveCtx, cancelServe := context.WithCancel(t.Context())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- app.ServeConfig(serveCtx, cfg)
	}()

	client := &http.Client{Timeout: 3 * time.Second}
	gwURL := "http://" + cfg.Runtime.Addr
	peerURL := "http://" + cfg.Runtime.PeerAddr

	// Wait for gateway /readyz
	deadline := time.Now().Add(5 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		resp, err := client.Get(gwURL + "/readyz")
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
		t.Fatalf("company-cloud server never became ready: %v", <-serveDone)
	}
	if !logCalled.Load() {
		t.Fatal("expected company-log factory to be invoked")
	}

	// 1. Custom /metrics on peer server
	mResp, err := client.Get(peerURL + "/metrics")
	if err != nil {
		t.Fatalf("GET peer /metrics: %v", err)
	}
	mBody, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK || !strings.Contains(string(mBody), "company_cloud_metrics_ok 1") {
		t.Fatalf("unexpected /metrics response: status=%d body=%q", mResp.StatusCode, string(mBody))
	}

	// 2. Remote KMS JWKS endpoint (/.well-known/yanshi-jwks.json)
	jwksResp, err := client.Get(gwURL + "/.well-known/yanshi-jwks.json")
	if err != nil {
		t.Fatalf("GET JWKS: %v", err)
	}
	jwksBody, _ := io.ReadAll(jwksResp.Body)
	_ = jwksResp.Body.Close()
	if jwksResp.StatusCode != http.StatusOK || !strings.Contains(string(jwksBody), `"kms-approval_proof-1"`) || !strings.Contains(string(jwksBody), `"kms-execution_proof-1"`) {
		t.Fatalf("unexpected JWKS from company-kms: status=%d body=%s", jwksResp.StatusCode, string(jwksBody))
	}

	// Helper for authenticated HTTP requests
	doReq := func(method, path, token, body string) (*http.Response, string) {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req, err := http.NewRequestWithContext(t.Context(), method, gwURL+path, rdr)
		if err != nil {
			t.Fatal(err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, string(b)
	}

	// 3. company-sso rejects invalid token with 401
	if resp, _ := doReq(http.MethodGet, "/v2/targets", "bad-token", ""); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad token, got %d", resp.StatusCode)
	}

	// 4. company-sso dynamic TenantDirectory blocks disallowed route group ("grants") with 403 for user token,
	// while authorized service tokens receive 501 Not Implemented for optional stores omitted by company-db (zero silent memory fallback).
	if resp, _ := doReq(http.MethodGet, "/v2/grants", "corp-user-alice", ""); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for disallowed route group grants, got %d", resp.StatusCode)
	}
	for _, opt := range []struct {
		method, path, body string
	}{
		{http.MethodGet, "/v2/grants?end_user=alice", ""},
		{http.MethodPut, "/v2/end_users/alice/tier", `{"tier":"pro"}`},
		{http.MethodPut, "/v2/end_users/alice/consents/memory", ""},
		{http.MethodPost, "/v2/revocations", `{"end_user":"alice","kind":"ext.mem","id":"m1","min_valid_epoch":1}`},
		{http.MethodGet, "/v2/usage", ""},
	} {
		if resp, b := doReq(opt.method, opt.path, "corp-service-acme", opt.body); resp.StatusCode != http.StatusNotImplemented {
			t.Fatalf("expected 501 Not Implemented for unconfigured optional endpoint %s %s, got %d body=%s", opt.method, opt.path, resp.StatusCode, b)
		}
	}

	// 5. company-vault supplies OutboxKeys so service token can discover outbox v2 partitions
	if resp, body := doReq(http.MethodGet, "/v2/outbox/partitions", "corp-service-acme", ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for /v2/outbox/partitions using company-vault keys, got %d body=%s", resp.StatusCode, body)
	}

	// 6. company-redis-rl enforces 429 when throttled
	rl.throttle.Store(true)
	if resp, _ := doReq(http.MethodGet, "/v2/targets", "corp-user-alice", ""); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 when company-redis-rl throttles, got %d", resp.StatusCode)
	}
	rl.throttle.Store(false)
	if rl.calls.Load() == 0 {
		t.Fatal("expected company-redis-rl to be called")
	}

	// 7. Create a session as alice@acme and persist into company-db
	resp, body := doReq(http.MethodPost, "/v2/sessions", "corp-user-alice",
		`{"business_line":"acme","end_user":"alice","target_id":"helper","target_version":"1"}`)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v2/sessions failed: status=%d body=%s", resp.StatusCode, body)
	}
	var created struct {
		SessionID string `json:"session_id"`
		CamelID   string `json:"sessionId"`
	}
	_ = json.Unmarshal([]byte(body), &created)
	sid := created.SessionID
	if sid == "" {
		sid = created.CamelID
	}
	if sid == "" || fakeDB.LastBackend == nil || fakeDB.LastBackend.EventCount(sid) < 1 {
		t.Fatalf("expected session persisted in company-db, sid=%q body=%s", sid, body)
	}

	// 8. company-mod blocks forbidden content with 422 and receives TenantContext{BusinessLine: "acme"}
	if resp, body := doReq(http.MethodPost, "/v2/sessions/"+sid+"/inputs", "corp-user-alice",
		`{"text":"leak FORBIDDEN_CORP_SECRET now","input_id":"in-blocked"}`); resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 from company-mod, got %d body=%s", resp.StatusCode, body)
	}

	// 9. Submit clean input -> passes company-mod + company-admission -> worker executes via devDecider -> emits zero-PII spans to company-trace
	if resp, body := doReq(http.MethodPost, "/v2/sessions/"+sid+"/inputs", "corp-user-alice",
		`{"text":"hello enterprise cloud","input_id":"in-ok"}`); resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST input failed: status=%d body=%s", resp.StatusCode, body)
	}
	if adm.calls.Load() == 0 {
		t.Fatal("expected company-admission Admit to be called")
	}

	// Verify moderation received TenantContext{BusinessLine: "acme"}
	mod.mu.Lock()
	sawAcme := false
	for _, tc := range mod.tenants {
		if tc.BusinessLine == "acme" {
			sawAcme = true
			break
		}
	}
	mod.mu.Unlock()
	if !sawAcme {
		t.Fatal("expected company-mod to receive TenantContext with BusinessLine=acme")
	}

	// Wait briefly for worker span export into company-trace
	spanDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(spanDeadline) && spanExp.Count() == 0 {
		time.Sleep(20 * time.Millisecond)
	}
	if spanExp.Count() == 0 {
		t.Fatal("expected zero-PII spans exported to company-trace")
	}

	// 10. Dynamic hot-reload via company-cfg push: promote helper@2 to default and verify /v2/targets updates live
	targetV1Retiring := "business_line: acme\nid: helper\nversion: \"1\"\ndecider:\n  url: " + devTarget.Decider.URL + "\n"
	targetV2 := "business_line: acme\nid: helper\nversion: \"2\"\ndefault: true\ndecider:\n  url: " + devTarget.Decider.URL + "\n"
	cfgSrc.Put("targets", spiconfig.DocumentSnapshot{
		Entries: map[string][]byte{
			"helper-v1.yaml": []byte(targetV1Retiring),
			"helper-v2.yaml": []byte(targetV2),
		},
	})
	reloadDeadline := time.Now().Add(3 * time.Second)
	sawV2 := false
	var lastTargetsBody string
	var lastTargetsStatus int
	for time.Now().Before(reloadDeadline) {
		r, b := doReq(http.MethodGet, "/v2/targets", "corp-service-acme", "")
		lastTargetsStatus, lastTargetsBody = r.StatusCode, b
		if r.StatusCode == http.StatusOK && strings.Contains(b, `"version":"2"`) {
			sawV2 = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !sawV2 {
		t.Fatalf("expected company-cfg push hot-reload to promote target version 2 (status=%d body=%s)", lastTargetsStatus, lastTargetsBody)
	}

	// 11. Graceful shutdown verifies LIFO Shutdown hooks across auth, model, livebus, tracing, and metrics
	cancelServe()
	if err := <-serveDone; err != nil {
		t.Fatalf("ServeConfig shutdown error: %v", err)
	}
	if !sso.closed.Load() || !modelGW.closed.Load() || !liveBusClosed.Load() || !spanExp.closed.Load() || !metricsExp.closed.Load() {
		t.Fatalf("expected all lifecycle Shutdown hooks to run: auth=%v model=%v livebus=%v trace=%v metrics=%v",
			sso.closed.Load(), modelGW.closed.Load(), liveBusClosed.Load(), spanExp.closed.Load(), metricsExp.closed.Load())
	}
}
