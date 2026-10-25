package xinli_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"yanshi/internal/capability"
	"yanshi/internal/mcpcap"
	"yanshi/internal/xinli"
)

func TestHTTPServerRetainsBusinessDataOnRestart(t *testing.T) {
	ctx := context.Background()
	store := xinli.NewMemStore()
	invoke := func(server *httptest.Server, name, id, args string) string {
		t.Helper()
		c := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
		session, err := c.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL, DisableStandaloneSSE: true, HTTPClient: &http.Client{Transport: headerTransport{}}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		r, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: json.RawMessage(args), Meta: mcp.Meta{"yanshi/business_line": "bl", "yanshi/end_user": "u", "yanshi/session": "day", "yanshi/call_id": id}})
		if err != nil {
			t.Fatal(err)
		}
		if r.IsError {
			t.Fatalf("MCP failed: %+v", r)
		}
		return r.Content[0].(*mcp.TextContent).Text
	}
	x := xinli.New(store)
	if err := x.RegisterDay(ctx, "bl", "u", "day", "2026-10-22"); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(x.Handler(xinli.HTTPOptions{Tokens: map[string]string{"bl": "test-token"}}))
	args := `{"exchange":"x1.0","title":"办公室装修","summary":"地板定为浅色","project":{"match":"new","name":"办公室装修"}}`
	first := invoke(srv, "file_exchange", "call-1", args)
	srv.Close()
	restarted := xinli.New(store)
	srv = httptest.NewServer(restarted.Handler(xinli.HTTPOptions{Tokens: map[string]string{"bl": "test-token"}}))
	defer srv.Close()
	if got := invoke(srv, "file_exchange", "call-1", args); got != first {
		t.Fatalf("retry changed result: %q != %q", got, first)
	}
	if got := invoke(srv, "list_projects", "read-1", `{}`); !strings.Contains(got, "P-0101 办公室装修") {
		t.Fatal(got)
	}
	if got := invoke(srv, "file_day", "day-result", `{"day":{"headline":"装修定稿"}}`); !strings.Contains(got, "2026-10-22") {
		t.Fatalf("restart changed the daily session date: %s", got)
	}
}

type headerTransport struct{}

func (headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer test-token")
	r.Header.Set("X-Yanshi-Business-Line", "bl")
	r.Header.Set("X-Yanshi-End-User", "u")
	r.Header.Set("X-Yanshi-Session", "day")
	return http.DefaultTransport.RoundTrip(r)
}

func TestMCPConnectionsKeepBusinessCredentialsIsolated(t *testing.T) {
	x := xinli.New(xinli.NewMemStore())
	srv := httptest.NewServer(x.Handler(xinli.HTTPOptions{Tokens: map[string]string{"first": "first-token", "second": "second-token"}}))
	defer srv.Close()
	c := &mcpcap.Connector{Servers: []mcpcap.Server{
		{Name: "xinli", BusinessLine: "first", URL: srv.URL, Timeout: time.Second, Headers: map[string]string{"Authorization": "Bearer first-token"}},
		{Name: "xinli", BusinessLine: "second", URL: srv.URL, Timeout: time.Second, Headers: map[string]string{"Authorization": "Bearer second-token"}},
	}}
	defer c.Close()
	for _, bl := range []string{"first", "second"} {
		tools, err := c.Tools(t.Context(), bl, []string{"xinli/list_projects"})
		if err != nil || len(tools) != 1 {
			t.Fatalf("discovery: %v, %d tools", err, len(tools))
		}
		if _, err := tools[0].Local.Invoke(t.Context(), capability.Invocation{SessionID: "sid", BusinessLine: bl, EndUser: "u", CallID: "read", Arguments: `{}`}); err != nil {
			t.Fatalf("%s used another business line's connection: %v", bl, err)
		}
	}
}

func TestHTTPRejectsMissingCredentialAndForgedIdentity(t *testing.T) {
	x := xinli.New(xinli.NewMemStore())
	srv := httptest.NewServer(x.Handler(xinli.HTTPOptions{Tokens: map[string]string{"bl": "test-token"}}))
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("uncredentialed request: %d", resp.StatusCode)
	}
	c := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	session, err := c.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: srv.URL, DisableStandaloneSSE: true, HTTPClient: &http.Client{Transport: headerTransport{}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	for _, meta := range []mcp.Meta{
		{"yanshi/business_line": "bl", "yanshi/end_user": "other", "yanshi/session": "day", "yanshi/call_id": "one"},
		{"yanshi/business_line": "bl", "yanshi/end_user": "u", "yanshi/session": "other", "yanshi/call_id": "two"},
		{"yanshi/business_line": "bl", "yanshi/end_user": "u", "yanshi/session": "day"},
	} {
		r, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "file_exchange", Arguments: json.RawMessage(`{"exchange":"x1.0","title":"不应写入","summary":"不应写入","project":{"match":"new","name":"不应写入"}}`), Meta: meta})
		if err != nil {
			t.Fatal(err)
		}
		if !r.IsError {
			t.Fatal("forged identity or missing call id was accepted")
		}
	}
	for _, eu := range []string{"u", "other"} {
		st, err := x.State(t.Context(), "bl", eu)
		if err != nil || len(st.Projects) != 0 {
			t.Fatalf("rejected request wrote data: %+v, %v", st, err)
		}
	}
}
