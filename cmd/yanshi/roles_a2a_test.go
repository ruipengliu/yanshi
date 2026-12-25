package main

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func TestStandaloneA2AOnlyReadsRoleConfiguration(t *testing.T) {
	t.Setenv("YANSHI_ADAPTER_TOKEN", "")
	dir := t.TempDir()
	err := serve([]string{"-roles", "adapter", "-mcp", dir, "-a2a-config", filepath.Join(dir, "registration.json"),
		"-providers", filepath.Join(dir, "unavailable.yaml"), "-model-concurrency", "-1"})
	if err == nil || err.Error() != "A2A requires YANSHI_ADAPTER_TOKEN" {
		t.Fatalf("独立适配器不应依赖模型或内核配置，err=%v", err)
	}
}

func TestInvalidA2ARegistrationsRejectedBeforeOpeningStores(t *testing.T) {
	for name, body := range map[string]string{
		"duplicate-destination": `[{"endpoint":"one","Endpoint":"two"}]`,
		"duplicate-capability":  `[{"spec":{"capability_id":"a","capability_id":"b"}}]`,
		"misnamed":              `[{"callbacktoken":"private"}]`,
		"trailing":              `[]{}`,
		"oversize":              "[]" + strings.Repeat(" ", (1<<20)-2) + "{}",
		"null":                  "null",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readA2ARegistrations(strings.NewReader(body))
			if err == nil || err.Error() != "invalid A2A registrations" {
				t.Fatalf("登记文件未被拒绝，err=%v", err)
			}
		})
	}
}

func TestReadA2ARegistrationAtLimit(t *testing.T) {
	const one = `[{"Endpoint":"https://example.invalid","callback_token":"private","spec":{"capability_id":"demo","idempotency_mode":1,"allowed_data_labels":["public"]}}]`
	entries, err := readA2ARegistrations(strings.NewReader(one + strings.Repeat(" ", (1<<20)-len(one))))
	if err != nil || len(entries) != 1 || entries[0].Spec.GetCapabilityId() != "demo" || entries[0].CallbackToken != "private" || entries[0].Endpoint == "" {
		t.Fatalf("合法登记未能完整读取，err=%v", err)
	}
}

const a2aCatalogJSON = `[{
    "adapter_id":"a2a","business_line":"biz","receiver_id":"a2a:travel-agent",
    "recipient":"travel-agent","resource":"reserve","operation":"book","policy_version":"p1",
    "params_schema_json":{"type":"object"},"risk":"high","approval_mode":"always",
    "approval_params":["task"],"optional_approval_params":["context"],"reconcile_ttl":"1h",
    "exit_kind":"third_party_a2a","local_destination":false,
    "spec":{"capability_id":"travel","capability_version":"v1","canonicalizer_version":"jcs",
        "idempotency_mode":2,"idempotency_window_seconds":20,"reconcile_mode":1,"cancel_mode":2,
        "requires_prepare":false,"allowed_data_labels":["public"]}
}]`

func a2aTestFile(t *testing.T, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func a2aTestJWKS(t *testing.T) string {
	t.Helper()
	keys, err := auth.NewKernelKeyring(clock.Real{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, purpose := range []auth.Purpose{auth.PurposeApprovalProof, auth.PurposeExecutionProof} {
		if err := keys.GenerateKey(purpose, "biz", string(purpose)); err != nil {
			t.Fatal(err)
		}
	}
	data, err := json.Marshal(keys.JWKS())
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestServeA2ARegisteredRecipient(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "")
	t.Setenv("YANSHI_ADAPTER_CATALOG", a2aTestFile(t, a2aCatalogJSON))
	t.Setenv("YANSHI_A2A_ADAPTER_URL", "")
	t.Setenv("YANSHI_A2A_JWKS_FILE", filepath.Join(t.TempDir(), "unmounted"))
	t.Setenv("YANSHI_A2A_DSN", "unavailable")
	logger := slog.New(slog.DiscardHandler)
	ctx := t.Context()
	cfg, err := parseServeConfig([]string{"-roles=gateway"})
	if err != nil {
		t.Fatal(err)
	}
	gw, err := prepareRuntime(cfg, nil, logger)
	if err != nil {
		t.Fatal(err)
	}
	q := wiring.AdapterLookup{BusinessLine: "biz", CapabilityID: "travel", CapabilityVersion: "v1", Recipient: "travel-agent", Resource: "reserve"}
	reg, err := gw.opts.AdapterCatalog.Resolve(ctx, q)
	if err != nil || reg.ApprovalMode != wiring.ApprovalModeAlways || reg.Risk != v2.Risk_RISK_HIGH || reg.ReconcileTTL != time.Hour ||
		reg.ReceiverID != "a2a:travel-agent" || len(gw.opts.EffectAdapterFactories) != 0 {
		t.Fatalf("gateway registration: %v", err)
	}
	q.Recipient = "other"
	if _, err := gw.opts.AdapterCatalog.Resolve(ctx, q); !errors.Is(err, wiring.ErrAdapterDestinationMismatch) {
		t.Fatal(err)
	}

	spec := proto.CloneOf(reg.Spec)
	spec.OptionalMeta = map[string]string{"token": "metadata-secret"}
	verifier, err := adapter.LoadVerifierFromJWKSFile(a2aTestFile(t, a2aTestJWKS(t)), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	local, err := a2a.New([]a2a.Registration{{
		Endpoint: "https://peer.invalid", Token: "peer-secret", CallbackToken: "callback-secret", Protocol: a2a.ProtocolVersion,
		Recipient: reg.Recipient, Resource: reg.Resource, Spec: spec, BusinessLines: []string{"biz"},
	}}, &a2a.MemStore{}, a2a.ControlledConfig{Verifier: verifier, Checker: &localA2ACheck{}}, clock.Real{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	handler := a2a.Handler{Adapter: local, Token: "internal"}
	old := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = old })
	calls := 0
	http.DefaultTransport = adapterTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.String() != "https://adapter.invalid"+a2a.HTTPPrefix+"descriptors" || req.Method != "POST" {
			return nil, errors.New("unexpected request")
		}
		calls++
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		for _, secret := range []string{"secret", "token", "endpoint", "peer.invalid", "dsn"} {
			if strings.Contains(w.Body.String(), secret) {
				t.Error("descriptor leaked peer configuration")
			}
		}
		return w.Result(), nil
	})
	t.Setenv("YANSHI_A2A_ADAPTER_URL", "https://adapter.invalid")
	cfg, err = parseServeConfig([]string{"-roles=worker"})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := prepareRuntime(cfg, nil, logger)
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.configureA2AWorker(ctx, cfg, "internal", nil); err != nil || calls != 1 {
		t.Fatalf("worker discovery: %v, calls=%d", err, calls)
	}
	k := wiring.New(wiring.Memory(worker.opts.Clock), worker.opts)
	client, ok := k.Options().EffectAdapters[a2a.AdapterID].(a2a.EffectClient)
	if !ok || client.RecordEvidence == nil {
		t.Fatal("missing controlled A2A client")
	}
	if _, ok := client.Receiver.(*a2a.Remote); !ok {
		t.Fatal("worker did not use remote receiver")
	}
	if _, err := client.Dispatch(ctx, effect.Effect{}); !errors.Is(err, adapter.ErrExecutionDenied) {
		t.Fatal("bare dispatch enabled")
	}

	cfg.roles["adapter"] = true
	cfg.a2aConfig, cfg.a2aAdapterURL = "local.json", ""
	if err := worker.configureA2AWorker(ctx, cfg, "internal", local); err != nil {
		t.Fatal(err)
	}
	worker.a2aRegs[0].ReceiverID = "other"
	if err := worker.configureA2AWorker(ctx, cfg, "internal", local); err == nil {
		t.Fatal("local mismatch accepted")
	}
}

func TestServeA2AMissingCatalogRejected(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "")
	t.Setenv("YANSHI_ADAPTER_CATALOG", "")
	t.Setenv("YANSHI_A2A_ADAPTER_URL", "")
	t.Setenv("YANSHI_ADAPTER_TOKEN", "")
	t.Setenv("YANSHI_ADAPTER_URL", "")
	path := a2aTestFile(t, a2aCatalogJSON)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-a2a-adapter-url=https://adapter.invalid"}, "-adapter-catalog"},
		{[]string{"-adapter-catalog=" + path}, "-a2a-adapter-url"},
		{[]string{"-adapter-catalog=" + path, "-a2a-adapter-url=https://adapter.invalid"}, "YANSHI_ADAPTER_TOKEN"},
	} {
		if err := serve(append([]string{"-roles=worker", "-mcp=" + t.TempDir()}, tc.args...)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("expected %s, got %v", tc.want, err)
		}
	}
}

func TestServeA2AWorkerCannotReadPeerCredentials(t *testing.T) {
	if _, err := parseServeConfig([]string{"-roles=worker", "-a2a-config=private.json"}); err == nil {
		t.Fatal("worker accepted private registrations")
	}
	for _, field := range []string{"endpoint", "token", "callback_token", "dsn", "Adapter_ID", "adapter_id", "unknown"} {
		data := strings.Replace(a2aCatalogJSON, `"adapter_id":`, `"`+field+`":"private-value","adapter_id":`, 1)
		if _, _, err := loadAdapterCatalog(a2aTestFile(t, data)); err == nil || strings.Contains(err.Error(), "private-value") {
			t.Errorf("unsafe field %s", field)
		}
	}
	for _, extra := range []string{`"optional_meta":{"token":"secret"},`, `"capabilityId":"travel",`, `"capability_id":"travel",`, `"dsn":"secret",`} {
		data := strings.Replace(a2aCatalogJSON, `"spec":{`, `"spec":{`+extra, 1)
		if _, _, err := loadAdapterCatalog(a2aTestFile(t, data)); err == nil {
			t.Errorf("accepted spec field %s", extra)
		}
	}
}

func TestServeA2AAdapterRejectsSigningKeys(t *testing.T) {
	for _, kind := range []string{"step", "approval", "execution"} {
		if _, err := parseServeConfig([]string{"-roles=adapter", "-a2a-config=private.json", "-kernel-" + kind + "-keys=secret"}); err == nil {
			t.Fatalf("accepted %s signer", kind)
		}
	}
	private := strings.Replace(a2aTestJWKS(t), `"kty":`, `"d":"private-value","kty":`, 1)
	cfg := &serveConfig{adapterJWKSFile: a2aTestFile(t, private), executionCheckURL: "https://gateway.invalid"}
	if _, _, err := configureA2A(t.Context(), cfg, "internal", nil, slog.New(slog.DiscardHandler)); err == nil || !strings.Contains(err.Error(), "JWKS") || strings.Contains(err.Error(), "private-value") {
		t.Fatalf("private JWKS: %v", err)
	}
}

func TestServeA2AProductionPreflight(t *testing.T) {
	t.Setenv("YANSHI_A2A_JWKS_FILE", "")
	t.Setenv("YANSHI_EXECUTION_CHECK_TOKEN", "")
	for _, args := range [][]string{
		{"-roles=gateway", "-a2a-adapter-url=https://adapter.invalid"},
		{"-roles=worker", "-a2a-adapter-url=https://secret@adapter.invalid"},
		{"-roles=worker", "-a2a-adapter-url=https://adapter.invalid?query"},
		{"-roles=worker", "-a2a-adapter-url=https://adapter.invalid#fragment"},
		{"-roles=worker", `-a2a-adapter-url=https://adapter.invalid/\bad`},
		{"-roles=adapter", "-a2a-config=a.json", "-production", "-execution-check-url=http://gateway.invalid"},
		{"-roles=adapter,worker", "-a2a-config=a.json", "-production"},
		{"-roles=adapter,gateway", "-a2a-config=a.json", "-production"},
		{"-roles=worker", "-a2a-adapter-url=http://adapter.invalid", "-production"},
	} {
		if _, err := parseServeConfig(args); err == nil || !strings.Contains(err.Error(), "a2a") && !strings.Contains(err.Error(), "execution-check-url") {
			t.Fatalf("unexpected validation %v: %v", args, err)
		}
	}
	cfg := &serveConfig{production: true, adapterJWKSFile: a2aTestFile(t, a2aTestJWKS(t))}
	check := func(want bool) {
		t.Helper()
		_, err := cfg.a2aControlled(t.Context(), &localA2ACheck{}, time.Now)
		if (err == nil) != want {
			t.Fatalf("controlled preflight: %v", err)
		}
	}
	check(false)
	cfg.executionCheckURL = "https://gateway.invalid"
	check(false)
	t.Setenv("YANSHI_EXECUTION_CHECK_TOKEN", "internal")
	check(true)
	cfg.adapterJWKSURL = "https://jwks.invalid"
	check(false)
	cfg.adapterJWKSFile = ""
	cfg.adapterJWKSURL = "http://jwks.invalid"
	check(false)
	cfg.adapterJWKSURL = ""
	check(false)

	cfg.adapterCatalog = a2aTestFile(t, a2aCatalogJSON)
	for _, role := range []string{"gateway", "worker"} {
		cfg.roles = map[string]bool{role: true}
		cfg.a2aAdapterURL = "https://adapter.invalid"
		if _, _, _, err := cfg.configureAdapterCatalog(&wiring.Options{}); err == nil || !strings.Contains(err.Error(), "signer") {
			t.Fatalf("missing %s signer: %v", role, err)
		}
	}
	_, regs, err := loadAdapterCatalog(cfg.adapterCatalog)
	if err != nil {
		t.Fatal(err)
	}
	r := regs[0]
	for _, change := range []func(*a2a.Descriptor){
		func(d *a2a.Descriptor) { d.AdapterID = "other" }, func(d *a2a.Descriptor) { d.ReceiverID = "other" },
		func(d *a2a.Descriptor) { d.BusinessLines = []string{"other"} }, func(d *a2a.Descriptor) { d.Resource = "other" },
		func(d *a2a.Descriptor) { d.Recipient = "other" }, func(d *a2a.Descriptor) { d.Spec.CapabilityId = "other" },
		func(d *a2a.Descriptor) { d.Spec.CapabilityVersion = "other" }, func(d *a2a.Descriptor) { d.Spec.CanonicalizerVersion = "other" },
		func(d *a2a.Descriptor) { d.Spec.IdempotencyMode = 1 }, func(d *a2a.Descriptor) { d.Spec.IdempotencyWindowSeconds++ },
		func(d *a2a.Descriptor) { d.Spec.CancelMode = 1 }, func(d *a2a.Descriptor) { d.Spec.ReconcileMode = 2 },
		func(d *a2a.Descriptor) { d.Spec.RequiresPrepare = true },
	} {
		d := a2a.Descriptor{AdapterID: r.AdapterID, ReceiverID: r.ReceiverID, Recipient: r.Recipient, Resource: r.Resource, Spec: proto.CloneOf(r.Spec)}
		change(&d)
		if verifyA2ACatalog([]a2a.Descriptor{d}, regs) == nil {
			t.Fatal("accepted mismatched A2A descriptor")
		}
	}
	if verifyA2ACatalog(nil, regs) == nil {
		t.Fatal("accepted missing remote A2A registration")
	}
}
