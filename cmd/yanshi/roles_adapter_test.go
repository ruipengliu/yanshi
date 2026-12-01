package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	adaptermcp "yanshi/internal/adapter/mcp"
	"yanshi/internal/agentview"
	"yanshi/internal/capability"
	"yanshi/internal/session"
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
	for _, role := range []string{"worker", "gateway", "l1"} {
		t.Run(role, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "nonexistent.json")
			err := serveWithL1([]string{"-roles", role, "-a2a-config", path, "-adapter-addr", "127.0.0.1:0"},
				func(context.Context, string, http.Handler) error {
					t.Fatal("L1 started with local A2A configuration")
					return nil
				})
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
	config := "name: crm\nbusiness_line: demo\nurl: https://external.invalid/mcp\nattests_speakers: true\nheaders:\n  Authorization: 'Bearer ${YANSHI_P1_ADAPTER_TEST_CRM_TOKEN}'\n"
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
			pageOptions, _ := req.Params.Meta["yanshi/page_options"].(map[string]any)
			if req.Params.Meta["yanshi/end_user"] != "u1" || pageOptions["max_tool_result"] != float64(320) {
				t.Error("adapter did not restore the invocation identity and page budget")
			}
			return &mcpsdk.CallToolResult{Content: []mcpsdk.Content{&mcpsdk.TextContent{Text: "found"}}}, nil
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
	if err != nil || len(tools) != 1 || !tools[0].Spec.ReadOnly {
		t.Fatalf("worker tools: %v, %v", tools, err)
	}
	out, err := tools[0].Local.Invoke(t.Context(), capability.Invocation{BusinessLine: "demo", EndUser: "u1", SessionID: "ses_v1_000_000_s1", Arguments: `{}`,
		State: &session.State{Seq: 10}, Agent: &agentview.Definition{Context: agentview.Context{MaxToolResult: 320}}})
	if err != nil || len(out) != 1 || out[0].GetText().GetText() != "found" {
		t.Fatalf("worker invocation: %v, %v", out, err)
	}
}
