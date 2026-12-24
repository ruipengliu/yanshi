package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func testMCPPageOptions(budget int) map[string]any {
	return map[string]any{"limit": 500, "max_chars": 6000, "gap_ms": 300000, "max_bytes": max(budget, 4096)}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func recordResponse(handler http.Handler, req *http.Request) *http.Response {
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w.Result()
}

func TestMCPDiscoveryAndInvocation(t *testing.T) {
	backend := mcpsdk.NewServer(&mcpsdk.Implementation{Name: "crm", Version: "1"}, nil)
	schema := json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`)
	backend.AddTool(&mcpsdk.Tool{Name: "search.customers", InputSchema: schema, Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true}},
		func(_ context.Context, req *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
			if req.Params.Meta["yanshi/end_user"] != "u1" || req.Params.Meta["yanshi/business_line"] != "demo" || !strings.Contains(string(req.Params.Arguments), "客户") {
				t.Error("MCP did not receive the invocation identity and arguments")
			}
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "客户"}, &mcpsdk.ImageContent{MIMEType: "image/png", Data: []byte("PNG")}}}, nil
		})
	var writes atomic.Int32
	backend.AddTool(&mcpsdk.Tool{Name: "write", InputSchema: schema, Annotations: &mcpsdk.ToolAnnotations{IdempotentHint: true}},
		func(context.Context, *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
			writes.Add(1)
			return &mcpsdk.CallToolResult{IsError: true, Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "refused"}}}, nil
		})
	backend.AddTool(&mcpsdk.Tool{Name: "page", InputSchema: schema, Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true}},
		func(context.Context, *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
			return &mcpsdk.CallToolResult{Meta: mcpsdk.Meta{"yanshi/page": map[string]string{"kind": "empty"}},
				Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "业务线文本由平台丢弃"}}}, nil
		})
	upstream := mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return backend }, &mcpsdk.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	registration := mcpcap.Server{Name: "crm", BusinessLine: "demo", URL: "https://external.invalid/mcp", Timeout: time.Second,
		AttestsSpeakers: true, Headers: map[string]string{"Authorization": "Bearer external-secret"}}
	registration.Tools.NoApproval, registration.Tools.TaintGated = []string{"write"}, []string{"write"}
	artifacts := &artifact.Service{Meta: artifact.NewMemMeta(), Blobs: artifact.NewMemBlobs(), IDs: ids.Random(), Clock: clock.Real{}}
	connector := &mcpcap.Connector{PageOptions: func(b int) any { return testMCPPageOptions(b) }, Servers: []mcpcap.Server{registration}, Artifacts: artifacts, HTTPClient: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != "external.invalid" || req.Header.Get("Authorization") != "Bearer external-secret" || req.Header.Get(tokenHeader) != "" {
			t.Error("credential was sent to the wrong destination")
		}
		if req.Header.Get("X-Yanshi-End-User") != "" && (req.Header.Get("X-Yanshi-Session") != "ses_v1_000_000_s1" || req.Header.Get("X-Yanshi-Business-Line") != "demo") {
			t.Error("MCP did not receive the invocation identity headers")
		}
		return recordResponse(upstream, req), nil
	})}}
	t.Cleanup(connector.Close)
	handler := Handler{Source: connector, Token: "internal-token"}
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != "adapter.invalid" || req.Header.Get("Authorization") != "" || req.Header.Get(tokenHeader) != "internal-token" {
			t.Error("Worker sent credentials for the wrong destination")
		}
		return recordResponse(handler, req), nil
	})}
	remote, err := NewRemoteSource("http://adapter.invalid", "internal-token", client)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	foreign, err := remote.Tools(ctx, "another-line", []string{"crm/*"})
	if err != nil || len(foreign) != 0 {
		t.Fatalf("foreign discovery: %v %v", foreign, err)
	}
	filtered, err := remote.Tools(ctx, "demo", []string{"crm/search.*"})
	if err != nil || len(filtered) != 1 {
		t.Fatalf("filtered discovery: %v %v", filtered, err)
	}
	list, err := remote.Tools(ctx, "demo", []string{"crm/*"})
	if err != nil || len(list) != 3 {
		t.Fatalf("discovery: %v %v", list, err)
	}
	local, err := connector.Tools(ctx, "demo", []string{"crm/*"})
	if err != nil || len(local) != len(list) {
		t.Fatalf("local discovery: %v %v", local, err)
	}
	byName := make(map[string]capability.Tool)
	for _, tool := range list {
		byName[tool.Spec.Name] = tool
	}
	args := capability.Invocation{BusinessLine: "demo", EndUser: "u1", SessionID: "ses_v1_000_000_s1", Arguments: `{"q":"客户"}`}
	for _, tool := range local {
		mirrored := byName[tool.Spec.Name]
		if !reflect.DeepEqual(mirrored.Spec, tool.Spec) || !reflect.DeepEqual(mirrored.Local.Spec(), tool.Spec) {
			t.Fatalf("remote spec differs from local for %s", tool.Spec.Name)
		}
		for _, inv := range []capability.Invocation{args, {Arguments: strings.Repeat("顾客", 201)}} {
			want := tool.Local.(capability.ApprovalSummarizer).ApprovalSummary(inv)
			if got := mirrored.Local.(capability.ApprovalSummarizer).ApprovalSummary(inv); got != want {
				t.Fatalf("summary for %s = %q, want %q", tool.Spec.Name, got, want)
			}
		}
	}
	write := byName[mcpcap.ToolName("crm", "write")]
	if !write.Spec.TaintGated || !write.Spec.Idempotent || write.Spec.ReadOnly || write.Spec.Risk != v2.Risk_RISK_LOW {
		t.Fatalf("legacy write spec changed: %+v", write.Spec)
	}
	declared := write.Local.(remoteTool).EffectSpec
	if declared.IdempotencyMode != v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE || declared.ReconcileMode != v2.ReconcileMode_RECONCILE_MODE_NONE || declared.CancelMode != v2.CancelMode_CANCEL_MODE_NONE {
		t.Fatalf("an MCP hint promoted an effect mode: %v", declared)
	}
	if declared.CapabilityVersion != capability.ToolVersion(write).CapabilityVersion {
		t.Fatal("discovery version mismatch")
	}
	if _, err := write.Local.Invoke(ctx, args); !errors.Is(err, adapter.ErrExecutionDenied) || writes.Load() != 0 {
		t.Fatalf("bare write = %v, calls=%d", err, writes.Load())
	}
	connector.Controlled = &mcpcap.ControlledConfig{ExecutionVerifier: testAuthority{}, Checker: testAuthority{}, AllowLegacyReadOnly: true}
	d := testWriteDispatch(t, write, args)
	if _, err := write.Local.(capability.ControlledInvoker).InvokeControlled(ctx, d); !capability.IsToolError(err) || err.Error() != "refused" || writes.Load() != 1 {
		t.Fatalf("tool error = %v", err)
	}
	search := byName[mcpcap.ToolName("crm", "search.customers")]
	blocks, err := search.Local.Invoke(ctx, args)
	if err != nil || len(blocks) != 2 || blocks[0].GetText().GetText() != "客户" || !strings.HasPrefix(blocks[1].GetMedia().GetUri(), "artifact://") {
		t.Fatalf("content = %v, %v", blocks, err)
	}
	if list, err := artifacts.List(ctx, args.SessionID); err != nil || len(list) != 1 || list[0].MimeType != "image/png" {
		t.Fatalf("session media artifact = %v, %v", list, err)
	}
	page := byName[mcpcap.ToolName("crm", "page")].Local.(capability.ResultInvoker)
	res, err := page.InvokeResult(ctx, args)
	if err != nil || string(res.Page) != `{"kind":"empty"}` || len(res.Content) != 0 {
		t.Fatalf("page = %+v, %v", res, err)
	}
	args.BusinessLine = "another-line"
	if _, err := search.Local.Invoke(ctx, args); err == nil {
		t.Fatal("a tool discovered for one line was invoked for another")
	}
	if _, err := remote.invoke(ctx, invokeRequest{BusinessLine: "another-line", Server: "crm", Tool: "search.customers"}); err == nil {
		t.Fatal("adapter invoked a tool across business lines")
	}
}

func TestMCPHandlerAuthentication(t *testing.T) {
	h := Handler{Token: "secret", Source: &mcpcap.Connector{}}
	for _, route := range []string{toolsPath, invokePath, controlledDispatchPath} {
		r := httptest.NewRequest(http.MethodPost, route, strings.NewReader(`{}`))
		r.Header.Set("Content-Type", "application/json")
		for _, token := range []string{"", "wrong"} {
			r.Header.Set(tokenHeader, token)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != http.StatusUnauthorized {
				t.Errorf("%s with conflicting or missing token: %d", route, w.Code)
			}
		}
	}
}

func TestMCPHasExternalCredentials(t *testing.T) {
	if HasExternalCredentials([]mcpcap.Server{{URL: "https://public.invalid"}}) {
		t.Fatal("a public registration has no credentials")
	}
	for _, server := range []mcpcap.Server{
		{Headers: map[string]string{"Authorization": "Bearer ${CRM_TOKEN}"}},
		{Headers: map[string]string{"X-Custom": ""}},
		{URL: "https://user:secret@external.invalid"},
	} {
		if !HasExternalCredentials([]mcpcap.Server{{}, server}) {
			t.Fatal("credential-bearing registration was missed")
		}
	}
}

// 传输测试固定复核裁决，真实签发与验签见连接器和端到端测试。
type testAuthority struct{}

func (testAuthority) VerifyExecutionProof(token, domain string, b adapter.ExecutionProofBinding) (adapter.TokenLifetime, error) {
	if token != "proof" || domain != "demo" || b.EndUser != "u1" {
		return adapter.TokenLifetime{}, adapter.ErrInvalidToken
	}
	return adapter.TokenLifetime{JTI: token, ExpiresAt: b.Deadline}, nil
}
func (testAuthority) CheckExecution(_ context.Context, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	return &v2.ExecutionCheckResponse{RequestId: req.RequestId, Authorized: true, RevocationEpoch: 1, ValidUntil: timestamppb.New(time.Now().Add(time.Second))}, nil
}

func testWriteDispatch(t *testing.T, tool capability.Tool, args capability.Invocation) *v2.ControlledDispatch {
	t.Helper()
	params := []byte(args.Arguments)
	sha, err := jcs.ParamsSHA256(params)
	if err != nil {
		t.Fatal(err)
	}
	projection := &v2.SafetyProjection{Recipient: "crm", PayloadSha256: sha}
	digests, err := adapter.ComputeDigestBinding(adapter.CommandInput{SessionID: args.SessionID, EffectID: "effect", CapabilityID: tool.Spec.Name, Recipient: "crm", ParamsJSON: params, Projection: projection})
	if err != nil {
		t.Fatal(err)
	}
	return &v2.ControlledDispatch{ProtocolVersion: 1,
		Request: &v2.DispatchRequest{EffectId: "effect", DispatchEpoch: 1, DeliveryNo: 1, CapabilityId: tool.Spec.Name, CapabilityVersion: capability.ToolVersion(tool).CapabilityVersion,
			Deadline: timestamppb.New(time.Now().Add(time.Minute)), ParamsSha256: sha},
		Command: &v2.BoundCommand{SessionId: args.SessionID, ExecId: "exec", BusinessLine: args.BusinessLine, EndUser: args.EndUser, AdapterId: effect.CapabilityAdapterID,
			ReceiverId: "mcp:crm", Recipient: "crm", Operation: tool.Spec.Name, Resource: "ticket", PolicyVersion: "v1", CanonicalizerVersion: "jcs", ProjectionSha256: digests.ProjectionSHA256,
			Payload: &v2.BoundCommand_Json{Json: &v2.JsonCommand{ParamsJson: params, SafetyProjection: projection}}},
		Authorization: &v2.Authorization{ExecutionProof: "proof", RevocationEpoch: 1, Approval: &v2.Authorization_Exempt{Exempt: &v2.ExemptExecution{}}}}
}

func TestControlledRoute(t *testing.T) {
	h := Handler{Source: &mcpcap.Connector{}}
	for _, tc := range []struct {
		method, content, body string
		want                  int
	}{
		{"GET", "application/json", "{}", 405},
		{"POST", "text/plain", "{}", 415},
		{"POST", "application/json", `{"protocolVersion":1,"protocolVersion":1}`, 400},
		{"POST", "application/x-protobuf", "invalid", 400},
	} {
		req := httptest.NewRequest(tc.method, controlledDispatchPath, strings.NewReader(tc.body))
		req.Header.Set("Content-Type", tc.content)
		res := recordResponse(h, req)
		res.Body.Close()
		if res.StatusCode != tc.want || res.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("status=%d headers=%v", res.StatusCode, res.Header)
		}
	}
	for _, tc := range []struct {
		status int
		cause  error
	}{{400, adapter.ErrInvalidToken}, {401, adapter.ErrInvalidToken}, {415, adapter.ErrInvalidToken}, {403, adapter.ErrExecutionDenied}, {502, nil}} {
		remote, err := NewRemoteSource("https://adapter.test", "", &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path != controlledDispatchPath || r.Header.Get("Content-Type") != "application/x-protobuf" {
				t.Fatal("wrong controlled route")
			}
			w := httptest.NewRecorder()
			w.WriteHeader(tc.status)
			return w.Result(), nil
		})})
		if err != nil {
			t.Fatal(err)
		}
		_, err = remote.invokeControlled(t.Context(), &v2.ControlledDispatch{})
		if err == nil || (tc.cause != nil && !errors.Is(err, tc.cause)) || (tc.cause == nil && (errors.Is(err, adapter.ErrExecutionDenied) || capability.IsToolError(err) || errors.Is(err, adapter.ErrInvalidToken))) {
			t.Errorf("HTTP %d = %v", tc.status, err)
		}
	}
}

func TestAdapterRejectsMalformedOrMixedPage(t *testing.T) {
	for _, response := range []invokeResponse{
		{Page: json.RawMessage(`{"foo":"bar"}`)},
		{Page: json.RawMessage(`{"kind":"empty"}`), Content: []json.RawMessage{json.RawMessage(`{"text":{"text":"unsafe"}}`)}},
	} {
		res, err := response.result()
		if !capability.IsToolError(err) || len(res.Page) != 0 || len(res.Content) != 0 {
			t.Fatalf("未拒绝适配器的非法页: %+v, %v", res, err)
		}
	}
}
