package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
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
	backend.AddTool(&mcpsdk.Tool{Name: "write", InputSchema: schema, Annotations: &mcpsdk.ToolAnnotations{IdempotentHint: true}},
		func(context.Context, *mcpsdk.CallToolRequest) (*mcpsdk.CallToolResult, error) {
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
	if !write.Spec.Idempotent || write.Spec.ReadOnly || write.Spec.Risk != v2.Risk_RISK_LOW {
		t.Fatalf("legacy write spec changed: %+v", write.Spec)
	}
	declared := write.Local.(remoteTool).EffectSpec
	if declared.IdempotencyMode != v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE || declared.ReconcileMode != v2.ReconcileMode_RECONCILE_MODE_NONE || declared.CancelMode != v2.CancelMode_CANCEL_MODE_NONE {
		t.Fatalf("an MCP hint promoted an effect mode: %v", declared)
	}
	if _, err := write.Local.Invoke(ctx, args); err == nil || err.Error() != "refused" {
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
	for _, route := range []string{toolsPath, invokePath} {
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
