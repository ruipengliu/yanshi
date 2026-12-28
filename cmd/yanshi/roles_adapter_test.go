package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"

	adaptermcp "github.com/ruipengliu/yanshi/internal/extensions/mcp"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func TestServeAdapterRoles(t *testing.T) {
	for _, role := range []string{"all", "adapter", "worker"} {
		roles, err := parseRoles(role)
		if err != nil || (role == "all" && (!roles["adapter"] || !roles["worker"])) || (role != "all" && (len(roles) != 1 || !roles[role])) {
			t.Fatalf("parseRoles(%q) = %v, %v", role, roles, err)
		}
	}
}

func TestServeA2AConfigRequiresAdapterRole(t *testing.T) {
	for _, role := range []string{"worker", "gateway"} {
		t.Run(role, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "nonexistent.json")
			err := serve([]string{"-roles", role, "-a2a-config", path, "-adapter-addr", "127.0.0.1:0"})
			if err == nil || err.Error() != "-a2a-config requires adapter role" {
				t.Fatalf("role %q accepted A2A configuration: %v", role, err)
			}
		})
	}
}

func TestServeAdapterWorkerCredentialGate(t *testing.T) {
	const unresolved = "YANSHI_P1_ADAPTER_TEST_EXTERNAL_KEY"
	t.Setenv(unresolved, "")
	t.Setenv("YANSHI_ADAPTER_URL", "")
	roles := map[string]bool{"worker": true}
	logger := slog.New(slog.DiscardHandler)
	dir := t.TempDir()
	config := "name: crm\nbusiness_line: demo\nurl: https://external.invalid/mcp\n"
	path := filepath.Join(dir, "crm.yaml")
	for _, extra := range []string{"", "headers:\n  Authorization: 'Bearer ${" + unresolved + "}'\n"} {
		if err := os.WriteFile(path, []byte(config+extra), 0o600); err != nil {
			t.Fatal(err)
		}
		err := serve([]string{"-roles", "worker", "-mcp", dir})
		if err == nil || !strings.Contains(err.Error(), "worker role without adapter role") || !strings.Contains(err.Error(), "-adapter-url") {
			t.Fatalf("worker startup with local MCP: %v", err)
		}
		source, local, err := configureMCPAccess(roles, dir, "http://adapter.invalid", "internal", nil, logger)
		if _, ok := source.(*adaptermcp.RemoteSource); err != nil || !ok || local != nil {
			t.Fatalf("worker with remote adapter: source=%T, local=%T, err=%v", source, local, err)
		}
	}
	if _, _, err := configureMCPAccess(roles, dir, "http://user:secret@adapter.invalid", "", nil, logger); err == nil {
		t.Fatal("worker accepted a URL containing credentials")
	}
	source, local, err := configureMCPAccess(roles, t.TempDir(), "", "", nil, logger)
	if err != nil || source != nil || local != nil {
		t.Fatalf("worker without MCP: source=%T, local=%T, err=%v", source, local, err)
	}
}

func TestServeAdapterListenPolicy(t *testing.T) {
	for _, test := range []struct {
		roles, addr, token, want string
		wantError                bool
	}{
		{roles: "all"},
		{roles: "adapter", want: "127.0.0.1:8081"},
		{roles: "all", addr: "[::1]:9191", want: "[::1]:9191"},
		{roles: "adapter", addr: ":9191", wantError: true},
		{roles: "adapter", addr: ":9191", token: "internal", want: ":9191"},
		{roles: "worker", addr: "127.0.0.1:9191", wantError: true},
	} {
		roles, err := parseRoles(test.roles)
		if err != nil {
			t.Fatal(err)
		}
		addr, err := adapterListenAddr(roles, test.addr, test.token)
		if addr != test.want || (err != nil) != test.wantError {
			t.Errorf("roles=%s, addr=%q: listen=%q, err=%v", test.roles, test.addr, addr, err)
		}
	}
}

type adapterTransport func(*http.Request) (*http.Response, error)

func (f adapterTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestServeAdapterSplitRolesCall(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.DiscardHandler)
	t.Setenv("YANSHI_P1_ADAPTER_TEST_CRM_TOKEN", "external-secret")
	config := "name: crm\nbusiness_line: demo\nurl: https://external.invalid/mcp\nheaders:\n  Authorization: 'Bearer ${YANSHI_P1_ADAPTER_TEST_CRM_TOKEN}'\n"
	if err := os.WriteFile(filepath.Join(dir, "crm.yaml"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	const token = "internal-adapter"
	source, connector, err := configureMCPAccess(map[string]bool{"adapter": true}, dir, "", token, nil, logger)
	if err != nil || source != nil || connector == nil {
		t.Fatalf("adapter role: source=%T, connector=%T, err=%v", source, connector, err)
	}
	t.Cleanup(connector.Close)
	combined, local, err := configureMCPAccess(map[string]bool{"worker": true, "adapter": true}, dir, "", token, nil, logger)
	if err != nil || local == nil || combined != local {
		t.Fatalf("combined roles: source=%T, connector=%T, err=%v", combined, local, err)
	}
	t.Cleanup(local.Close)
	backend := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "crm", Version: "1"}, nil)
	backend.AddTool(&mcpsdk.Tool{Name: "lookup", InputSchema: json.RawMessage(`{"type":"object"}`), Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true}},
		func(_ context.Context, req *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
			if req.Params.Meta["yanshi/end_user"] != "u1" {
				t.Error("adapter did not restore the invocation identity")
			}
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "found"}}}, nil
		})
	backend.AddTool(&mcpsdk.Tool{Name: "write", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
		t.Error("bare write reached upstream")
		return &mcpsdk.CallToolResult{}, nil
	})
	upstream := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return backend }, &mcpsdk.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	connector.HTTPClient = &http.Client{Transport: adapterTransport(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "Bearer external-secret" || r.URL.Host != "external.invalid" {
			t.Error("Adapter did not expand the configured upstream credential")
		}
		w := httptest.NewRecorder()
		upstream.ServeHTTP(w, r)
		return w.Result(), nil
	})}
	t.Setenv("YANSHI_P1_ADAPTER_TEST_CRM_TOKEN", "")
	mux := serveAdapterMux(connector, token)
	client := &http.Client{Transport: adapterTransport(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Yanshi-Adapter-Token") != token || r.URL.Host != "adapter.invalid" {
			t.Error("Worker sent unexpected credentials or connected to the upstream directly")
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Result(), nil
	})}
	worker, workerLocal, err := configureMCPAccess(map[string]bool{"worker": true}, dir, "http://adapter.invalid", token, client, logger)
	if err != nil || workerLocal != nil {
		t.Fatalf("worker role: connector=%T, err=%v", workerLocal, err)
	}
	tools, err := worker.Tools(t.Context(), "demo", []string{"crm/*"})
	if err != nil || len(tools) != 2 || !tools[0].Spec.ReadOnly {
		t.Fatalf("worker tools: %v, %v", tools, err)
	}
	if _, err := tools[1].Local.Invoke(t.Context(), capability.Invocation{BusinessLine: "demo", Arguments: "{}"}); !errors.Is(err, adapter.ErrExecutionDenied) {
		t.Fatalf("bare write: %v", err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	clk := clock.Real{}
	keys, err := auth.NewKernelKeyring(clk, 0)
	must(err)
	must(keys.GenerateKey(auth.PurposeExecutionProof, "demo", "worker"))
	jwks, err := json.Marshal(keys.JWKS())
	must(err)
	path := filepath.Join(dir, "public.json")
	must(os.WriteFile(path, jwks, 0600))
	t.Setenv("YANSHI_ADAPTER_JWKS_FILE", path)
	t.Setenv("YANSHI_ADAPTER_JWKS_URL", "")
	t.Setenv("YANSHI_EXECUTION_CHECK_URL", "https://gateway.test")
	t.Setenv("YANSHI_EXECUTION_CHECK_TOKEN", "check-token")
	cfg, err := parseServeConfig([]string{"-roles=adapter"})
	must(err)
	standalone := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk})
	must(cfg.configureMCPControlled(t.Context(), connector, standalone))
	if _, ok := connector.Controlled.Checker.(*adapter.HTTPExecutionChecker); !ok {
		t.Fatal("standalone checker not configured")
	}
	if _, err := tools[0].Local.Invoke(t.Context(), capability.Invocation{BusinessLine: "demo", Arguments: "{}"}); !errors.Is(err, adapter.ErrExecutionDenied) {
		t.Fatal("bare read allowed")
	}
	combinedKernel := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, Security: wiring.SecurityOptions{KernelKeys: keys}})
	must(cfg.configureMCPControlled(t.Context(), local, combinedKernel))
	if _, ok := local.Controlled.ExecutionVerifier.(*adapter.StaticVerifier); !ok || local.Controlled.Checker == nil {
		t.Fatal("combined verifier missing")
	}

	// 复核经独立 HTTP 客户端，只给网关发送业务线服务令牌。
	checks := 0
	gateway := &http.Client{Transport: adapterTransport(func(r *http.Request) (*http.Response, error) {
		checks++
		if r.URL.Host != "gateway.test" || r.URL.Path != "/v2/internal/effects/check-execution" || r.Header.Get("Authorization") != "Bearer check-token" || r.Header.Get("X-Yanshi-Adapter-Token") != "" {
			t.Fatal("wrong check destination or credentials")
		}
		raw, err := io.ReadAll(r.Body)
		must(err)
		check, err := v2.DecodeExecutionCheckRequestProto(raw)
		must(err)
		body, err := proto.Marshal(&v2.ExecutionCheckResponse{RequestId: check.RequestId, Authorized: true, RevocationEpoch: 1, ValidUntil: timestamppb.New(time.Now().Add(time.Second))})
		must(err)
		w := httptest.NewRecorder()
		w.Write(body)
		return w.Result(), nil
	})}
	connector.Controlled.Checker, err = adapter.NewHTTPExecutionChecker(cfg.executionCheckURL, os.Getenv("YANSHI_EXECUTION_CHECK_TOKEN"), gateway)
	must(err)
	d := signedLookup(t, keys, tools[0])
	out, err := tools[0].Local.(capability.ControlledInvoker).InvokeControlled(t.Context(), d)
	if err != nil || checks != 1 || len(out.Content) != 1 || out.Content[0].GetText().GetText() != "found" {
		t.Fatalf("controlled lookup: %v, %v, checks=%d", out, err, checks)
	}

	private := strings.Replace(string(jwks), `"kty":`, `"d":"private","kty":`, 1)
	must(os.WriteFile(path, []byte(private), 0600))
	if err := cfg.configureMCPControlled(t.Context(), connector, standalone); err == nil {
		t.Fatal("accepted private key field")
	}
	cfg.adapterJWKSURL = "https://gateway.test/keys"
	if err := cfg.configureMCPControlled(t.Context(), connector, standalone); err == nil {
		t.Fatal("accepted conflicting JWKS sources")
	}
	cfg.adapterJWKSFile = ""
	cfg.executionCheckURL = ""
	if err := cfg.configureMCPControlled(t.Context(), connector, standalone); err == nil {
		t.Fatal("accepted missing check URL")
	}
}

func signedLookup(t *testing.T, keys *auth.KernelKeyring, tool capability.Tool) *v2.ControlledDispatch {
	t.Helper()
	now := time.Now().Truncate(time.Second)
	params := []byte("{}")
	digest, err := jcs.ParamsSHA256(params)
	if err != nil {
		t.Fatal(err)
	}
	projection := &v2.SafetyProjection{Recipient: "crm", PayloadSha256: digest}
	const sessionID = "ses_v1_000_000_s1"
	digests, err := adapter.ComputeDigestBinding(adapter.CommandInput{SessionID: sessionID, EffectID: "eff", CapabilityID: tool.Spec.Name, Recipient: "crm", ParamsJSON: params, Projection: projection})
	if err != nil {
		t.Fatal(err)
	}
	labels, err := auth.ComputeDataLabelsSHA256(nil)
	if err != nil {
		t.Fatal(err)
	}
	b := auth.ExecutionProofBinding{Audience: effect.CapabilityAdapterID, AdapterID: effect.CapabilityAdapterID, ReceiverID: "mcp:crm",
		ProtocolVersion: 1, SessionID: sessionID, SessionSeq: 10, ExecID: "exec", EffectID: "eff", BusinessLine: "demo", EndUser: "u1", Resource: "customer", Recipient: "crm",
		Operation: tool.Spec.Name, CapabilityID: tool.Spec.Name, CapabilityVersion: capability.ToolVersion(tool).CapabilityVersion,
		ParamsSHA256: digest, DataLabelsSHA256: labels, ProjectionSHA256: digests.ProjectionSHA256, CanonicalizerVersion: "jcs", PolicyVersion: "v1",
		DispatchEpoch: 1, DeliveryNo: 1, RevocationEpoch: 1, Deadline: now.Add(time.Minute)}
	proof, err := keys.SignExecutionProof("demo", b, auth.KernelTokenLifetime{IssuedAt: now, ExpiresAt: b.Deadline, JTI: "jti"})
	if err != nil {
		t.Fatal(err)
	}
	return &v2.ControlledDispatch{ProtocolVersion: 1,
		Request: &v2.DispatchRequest{EffectId: b.EffectID, CapabilityId: b.CapabilityID, CapabilityVersion: b.CapabilityVersion, ParamsSha256: digest, Deadline: timestamppb.New(b.Deadline), DeliveryNo: 1, DispatchEpoch: 1},
		Command: &v2.BoundCommand{SessionId: b.SessionID, SessionSeq: b.SessionSeq, ExecId: b.ExecID, BusinessLine: b.BusinessLine, EndUser: b.EndUser, AdapterId: b.AdapterID, ReceiverId: b.ReceiverID, Recipient: b.Recipient,
			Resource: b.Resource, Operation: b.Operation, ProjectionSha256: b.ProjectionSHA256, CanonicalizerVersion: b.CanonicalizerVersion, PolicyVersion: b.PolicyVersion,
			Payload: &v2.BoundCommand_Json{Json: &v2.JsonCommand{ParamsJson: params, SafetyProjection: projection}}},
		Authorization: &v2.Authorization{RevocationEpoch: 1, ExecutionProof: proof, Approval: &v2.Authorization_Exempt{Exempt: &v2.ExemptExecution{}}}}
}

func TestStandaloneAdapterForbidsSigningKeys(t *testing.T) {
	for _, flag := range []string{"-kernel-step-keys", "-kernel-approval-keys", "-kernel-execution-keys"} {
		if _, err := parseServeConfig([]string{"-roles=adapter", flag, "keys"}); err == nil || !strings.Contains(err.Error(), flag) {
			t.Errorf("%s: %v", flag, err)
		}
	}
}

func TestStandaloneAdapterRejectsAmbiguousJWKSURL(t *testing.T) {
	kernel := wiring.New(wiring.Memory(clock.Real{}), wiring.Options{})
	// 即使复核服务不可达，也必须在发起网络请求前报告配置错误。
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, raw := range []string{"http://gateway.test/keys", "https:///keys", "https://user@gateway.test", "https://gateway.test:abc", "https://gateway.test/keys#", `https://gateway.test/keys\extra`} {
		cfg := serveConfig{adapterJWKSURL: raw, executionCheckURL: "https://gateway.test"}
		if err := cfg.validateMCPControlled(&mcpcap.Connector{}); err == nil || !strings.Contains(err.Error(), "-adapter-jwks-url") {
			t.Errorf("JWKS URL %q: expected preflight error, got %v", raw, err)
		}
		err := cfg.configureMCPControlled(ctx, &mcpcap.Connector{}, kernel)
		if err == nil || !strings.Contains(err.Error(), "-adapter-jwks-url") {
			t.Errorf("JWKS URL %q: expected configuration error, got %v", raw, err)
		}
	}
}

func TestStandaloneAdapterProductionK8sFlags(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "/etc/yanshi/shards/shards.json")
	t.Setenv("YANSHI_MODERATION_URL", "https://moderation.example.invalid/check")
	t.Setenv("YANSHI_S3_ACCESS_KEY", "k")
	t.Setenv("YANSHI_S3_SECRET_KEY", "s")
	t.Setenv("YANSHI_PEER_TOKEN", "peer")
	t.Setenv("YANSHI_ADAPTER_TOKEN", "adapter")
	cfg, err := parseServeConfig([]string{
		"-production", "-moderation=http", "-s3-ssl", "-roles=adapter",
		"-adapter-addr=0.0.0.0:8081", "-peer-addr=0.0.0.0:7070",
		"-peer-advertise=http://10.0.0.2:7070", "-drain-timeout=30s",
		"-storage=postgres", "-migrate=false", "-auth=jwt",
		"-targets=/etc/yanshi/targets", "-businesslines=/etc/yanshi/businesslines",
		"-pricing=/etc/yanshi/pricing/pricing.yaml", "-blob=s3", "-notify-shards=16",
	})
	if err != nil {
		t.Fatalf("parseServeConfig: %v", err)
	}
	addr, err := adapterListenAddr(cfg.roles, cfg.adapterAddr, "adapter")
	if err != nil {
		t.Fatalf("adapterListenAddr: %v", err)
	}
	if addr != "0.0.0.0:8081" {
		t.Fatalf("adapterListenAddr = %q, want 0.0.0.0:8081", addr)
	}
}
