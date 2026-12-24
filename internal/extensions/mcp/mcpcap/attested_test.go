package mcpcap_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func testMCPPageOptions(budget int) any {
	return map[string]any{"limit": 500, "max_chars": 6000, "gap_ms": 300000, "max_bytes": max(budget, 4096)}
}

func TestAttestedRegistrationAndBusinessLine(t *testing.T) {
	var seenOptions atomic.Int32
	srv := mcp.NewServer(&mcp.Implementation{Name: "ack", Version: "1"}, nil)
	srv.AddTool(&mcp.Tool{Name: "save", InputSchema: json.RawMessage(`{"type":"object"}`), Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if options, ok := req.Params.Meta["yanshi/page_options"]; ok {
				raw, _ := json.Marshal(options)
				seenOptions.Add(1)
				var fields map[string]any
				_ = json.Unmarshal(raw, &fields)
				if fields["limit"] != float64(500) || fields["max_chars"] != float64(6000) || fields["gap_ms"] != float64(300000) {
					t.Error("invalid page options")
				}
			}
			res := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "saved"}}}
			res.Meta = mcp.Meta{"yanshi/page": map[string]string{"kind": "empty"}}
			return res, nil
		})
	hs := httptest.NewTestServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
	client := hs.Client()
	for _, declared := range []bool{false, true} {
		conn := &mcpcap.Connector{HTTPClient: client, PageOptions: testMCPPageOptions, Servers: []mcpcap.Server{{Name: "ack", BusinessLine: "bl", URL: hs.URL, Timeout: time.Second, AttestsSpeakers: declared}}}
		t.Cleanup(conn.Close)
		tools, err := conn.Tools(context.Background(), "bl", []string{"ack/*"})
		if err != nil || len(tools) != 1 {
			t.Fatalf("tools: %d, %v", len(tools), err)
		}
		for _, bl := range []string{"bl", "other"} {
			res, err := tools[0].Local.(capability.ResultInvoker).InvokeResult(context.Background(), capability.Invocation{BusinessLine: bl, SessionID: "ses_v1_000_000_s", Arguments: `{}`})
			if err != nil {
				t.Fatal(err)
			}
			if (len(res.Page) > 0) != (declared && bl == "bl") || (model.Text(res.Content) == "saved") == (declared && bl == "bl") {
				t.Fatalf("declared %v, business line %s: %+v", declared, bl, res)
			}
		}
		foreign, err := conn.Tools(context.Background(), "other", []string{"ack/*"})
		if err != nil || len(foreign) != 0 {
			t.Fatalf("foreign tools = %v, %v", foreign, err)
		}
	}
	if seenOptions.Load() != 2 {
		t.Fatal("missing page_options")
	}
}

func TestLoadAttestedRegistration(t *testing.T) {
	for _, value := range []string{"", "true", "false", "invalid"} {
		dir := t.TempDir()
		body := "name: ack\nbusiness_line: bl\nurl: https://example.com/mcp\n"
		if value != "" {
			body += "attests_speakers: " + value + "\n"
		}
		if err := os.WriteFile(filepath.Join(dir, "ack.yaml"), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		servers, err := mcpcap.LoadDir(dir)
		if value == "invalid" {
			if err == nil {
				t.Fatal("invalid attests_speakers accepted")
			}
			continue
		}
		if err != nil || len(servers) != 1 || servers[0].AttestsSpeakers != (value == "true") {
			t.Fatalf("acks %s: %+v, %v", value, servers, err)
		}
	}
}

func TestAttestedConnectorRequiresPageOptions(t *testing.T) {
	var called atomic.Bool
	srv := mcp.NewServer(&mcp.Implementation{Name: "ack", Version: "1"}, nil)
	srv.AddTool(&mcp.Tool{Name: "read", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			called.Store(true)
			return &mcp.CallToolResult{}, nil
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	hs := httptest.NewTestServer(t, handler)
	conn := &mcpcap.Connector{HTTPClient: hs.Client(), Servers: []mcpcap.Server{{Name: "ack", BusinessLine: "bl", URL: hs.URL, Timeout: time.Second, AttestsSpeakers: true}}}
	defer conn.Close()
	tools, err := conn.Tools(t.Context(), "bl", []string{"ack/*"})
	if err != nil || len(tools) != 1 {
		t.Fatalf("工具 = %v，错误 = %v", tools, err)
	}
	inv := capability.Invocation{BusinessLine: "bl", SessionID: "ses_v1_000_000_s", Arguments: "{}"}
	if _, err := tools[0].Local.Invoke(t.Context(), inv); err == nil || !strings.Contains(err.Error(), "分页策略未配置") {
		t.Fatalf("分页策略缺失时的错误 = %v", err)
	}
	if called.Load() {
		t.Fatal("缺少分页策略时仍然调用了 MCP 工具")
	}
}

func TestAttestedPageValidation(t *testing.T) {
	const first = `{"ref":"57.0","speaker":"wearer","text":"本人"}`
	const second = `{"ref":"57.1","speaker":"other","speaker_key":"peer","speaker_ref":"P-1","text":"他人","spoken_at":"2026-01-02T03:04:05Z","time_zone":"UTC"}`
	page := func(segments ...string) string {
		return `{"kind":"page","span":"57.0","segments":[` + strings.Join(segments, ",") + `]}`
	}
	for _, tc := range []struct {
		name, raw string
		valid     bool
	}{
		{"empty", `{"kind":"empty"}`, true},
		{"in progress", `{"kind":"in_progress","span":"57.0","last_at":"2026-01-02T03:04:05Z"}`, true},
		{"mixed", page(first, second), true},
		{"continuation", `{"kind":"page","span":"57.0","cont":true,"ended":true,"done":true,"segments":[` + second + `]}`, true},
		{"array", `[]`, false},
		{"null", `null`, false},
		{"empty object", `{}`, false},
		{"unknown", `{"foo":"bar"}`, false},
		{"unknown kind", `{"kind":"forged"}`, false},
		{"wrong case", `{"Kind":"empty"}`, false},
		{"duplicate", `{"kind":"forged","kind":"empty"}`, false},
		{"extra", `{"kind":"empty","text":"unsafe"}`, false},
		{"null field", `{"kind":"empty","segments":null}`, false},
		{"empty with segments", `{"kind":"empty","segments":[` + first + `]}`, false},
		{"missing timestamp", `{"kind":"in_progress","span":"57.0"}`, false},
		{"missing span", `{"kind":"page","segments":[` + first + `]}`, false},
		{"no segments", page(), false},
		{"malformed segments", `{"kind":"page","span":"57.0","segments":"unsafe"}`, false},
		{"missing speaker", page(`{"ref":"57.0","text":"unsafe"}`), false},
		{"unknown speaker", page(strings.Replace(first, "wearer", "user", 1)), false},
		{"missing key", page(strings.Replace(first, "wearer", "other", 1)), false},
		{"missing text", page(`{"ref":"57.0","speaker":"wearer"}`), false},
		{"extra segment field", page(`{"ref":"57.0","speaker":"wearer","text":"x","redacted":true}`), false},
		{"invalid ref", page(strings.Replace(first, "57.0", "invalid", 1)), false},
		{"duplicate ref", page(first, first), false},
		{"unordered", page(second, first), false},
		{"too long", page(strings.Replace(first, "本人", strings.Repeat("a", 2001), 1)), false},
		{"too many bytes", page(strings.Replace(first, "本人", strings.Repeat("字", 1500), 1)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := (mcpcap.PageValidator{}).AttestedSegments([]byte(tc.raw))
			if tc.valid && err != nil || !tc.valid && !capability.IsToolError(err) {
				t.Fatalf("valid=%v, err=%v", tc.valid, err)
			}
		})
	}
}

func TestAttestedConnectorRejectsForgedPage(t *testing.T) {
	srv := mcp.NewServer(&mcp.Implementation{Name: "ack", Version: "1"}, nil)
	srv.AddTool(&mcp.Tool{Name: "read", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Meta: mcp.Meta{"yanshi/page": req.Params.Arguments}, Content: []mcp.Content{&mcp.TextContent{Text: "unsafe"}}}, nil
		})
	hs := httptest.NewTestServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}))
	client := hs.Client()
	conn := &mcpcap.Connector{HTTPClient: client, PageOptions: func(int) any {
		return map[string]int{"limit": 1, "max_chars": 2, "max_bytes": 512}
	}, Servers: []mcpcap.Server{{Name: "ack", BusinessLine: "bl", URL: hs.URL, Timeout: time.Second, AttestsSpeakers: true}}}
	defer conn.Close()
	tools, err := conn.Tools(t.Context(), "bl", []string{"ack/*"})
	if err != nil || len(tools) != 1 {
		t.Fatalf("tools = %v, %v", tools, err)
	}
	for _, args := range []string{
		`{}`, `{"foo":"bar"}`, `{"kind":"page","span":"1.0","segments":[{"speaker":"wearer","text":"unsafe"}]}`,
		`{"kind":"page","span":"1.0","segments":[{"ref":"1.0","speaker":"wearer","text":"abc"}]}`,
		`{"kind":"page","span":"1.0","segments":[{"ref":"1.0","speaker":"wearer","text":"a"},{"ref":"1.1","speaker":"wearer","text":"b"}]}`,
	} {
		res, err := tools[0].Local.(capability.ResultInvoker).InvokeResult(t.Context(), capability.Invocation{BusinessLine: "bl", Arguments: args})
		if !capability.IsToolError(err) || len(res.Page) != 0 || len(res.Content) != 0 || strings.Contains(err.Error(), "unsafe") {
			t.Fatalf("伪造页未拒绝或泄露正文: %+v, %v", res, err)
		}
	}
}
