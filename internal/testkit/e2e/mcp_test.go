package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// TestRemoteMCPToolNeedsApproval：远程 MCP Server 中未声明只读的工具，经审批后才执行（docs/guides/configuration.md）。
func TestRemoteMCPToolNeedsApproval(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := mcp.NewServer(&mcp.Implementation{Name: "crm", Version: "1"}, nil)
	srv.AddTool(&mcp.Tool{Name: "create_ticket", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			calls.Add(1)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "工单 T-1"}}}, nil
		})
	hs := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
	defer hs.Close()

	st := memStores()
	conn := &mcpcap.Connector{Servers: []mcpcap.Server{{Name: "crm", BusinessLine: "bl", URL: hs.URL, Timeout: 5 * time.Second}}, Artifacts: st.artifacts}
	defer conn.Close()
	st.mcp = conn
	e := &env{t: t, srv: instance(t, st, 2, true)}
	sid := e.newSession()
	e.do(http.MethodPost, "/v2/sessions/"+sid+"/inputs", map[string]string{"text": `call mcp_crm__create_ticket {"title":"打印机坏了"}`}, nil)
	v := e.until(sid, func(v sessionView) bool {
		return len(v.Executions) == 1 && v.Executions[0].Waiting != nil && v.Executions[0].Waiting.Kind == "approval"
	})
	if calls.Load() != 0 {
		t.Fatal("executed before approval")
	}
	e.do(http.MethodPost, "/v2/sessions/"+sid+"/approvals/"+v.Executions[0].Waiting.EffectID, map[string]bool{"approve": true}, nil)
	e.until(sid, func(v sessionView) bool { return e.lastExecDoneWithOutput(sid, v) })
	if got := e.lastAssistantText(sid); got != "done: 工单 T-1" || calls.Load() != 1 {
		t.Fatalf("assistant = %q, calls = %d", got, calls.Load())
	}
}

func TestRemoteMCPTaintGatedApproval(t *testing.T) {
	t.Parallel()
	var searches, tickets atomic.Int32
	srv := mcp.NewServer(&mcp.Implementation{Name: "crm", Version: "1"}, nil)
	schema := json.RawMessage(`{"type":"object"}`)
	srv.AddTool(&mcp.Tool{Name: "search_customer", InputSchema: schema, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			searches.Add(1)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "客户 C-1001"}}}, nil
		})
	srv.AddTool(&mcp.Tool{Name: "create_ticket", InputSchema: schema},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			tickets.Add(1)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "工单 T-1"}}}, nil
		})
	hs := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
	t.Cleanup(hs.Close)

	st := memStores()
	reg := mcpcap.Server{Name: "crm", BusinessLine: "bl", URL: hs.URL, Timeout: 5 * time.Second}
	reg.Tools.NoApproval = []string{"create_ticket"}
	reg.Tools.TaintGated = []string{"create_ticket"}
	conn := &mcpcap.Connector{Servers: []mcpcap.Server{reg}}
	t.Cleanup(conn.Close)
	st.mcp = conn
	api := instance(t, st, 2, true)

	for _, tc := range []struct {
		name        string
		searchFirst bool
		approve     bool
		wantTickets int32
		replyPrefix string
	}{
		{"clean", false, false, 1, "done: 工单 T-1"},
		{"approve after search", true, true, 1, "done: 工单 T-1"},
		{"deny after search", true, false, 0, "done: [error] denied:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &env{t: t, srv: api}
			sid := e.newSession()
			path := "/v2/sessions/" + sid
			beforeSearches, beforeTickets := searches.Load(), tickets.Load()
			input := `call mcp_crm__create_ticket {"customer_id":"C-1001"}`
			if tc.searchFirst {
				input = "call mcp_crm__search_customer\n" + input
			}
			if status := e.do(http.MethodPost, path+"/inputs", map[string]string{"text": input}, nil); status != http.StatusAccepted {
				t.Fatalf("submit input: HTTP %d", status)
			}
			v := e.until(sid, func(v sessionView) bool {
				return len(v.Executions) == 1 && (v.Executions[0].Waiting != nil || (v.Executions[0].Status == "done" && e.hasOutputForExec(sid, v.Executions[0].ExecID)))
			})
			waiting := v.Executions[0].Waiting
			if tc.searchFirst {
				if waiting == nil || waiting.Kind != "approval" {
					t.Fatalf("expected approval for create_ticket, got %+v", v.Executions[0])
				}
				if searches.Load() != beforeSearches+1 || tickets.Load() != beforeTickets {
					t.Fatal("expected only the search to execute before approval")
				}
				if status := e.do(http.MethodPost, path+"/approvals/"+waiting.EffectID, map[string]bool{"approve": tc.approve}, nil); status != http.StatusNoContent {
					t.Fatalf("decide approval: HTTP %d", status)
				}
				e.until(sid, func(v sessionView) bool {
					st, ok := lastExec(v)
					return ok && st == "done" && e.hasOutputForExec(sid, v.Executions[len(v.Executions)-1].ExecID)
				})
			} else if waiting != nil {
				t.Fatalf("clean context should not wait for approval: %+v", waiting)
			}
			if got := tickets.Load() - beforeTickets; got != tc.wantTickets {
				t.Errorf("create_ticket executed %d times, want %d", got, tc.wantTickets)
			}
			if got := e.lastAssistantText(sid); !strings.HasPrefix(got, tc.replyPrefix) {
				t.Errorf("assistant = %q, want prefix %q", got, tc.replyPrefix)
			}
		})
	}
}

// TestDeviceMCPBridge：电脑端 SDK 把本机 MCP Server 桥接为设备能力，经 Inbox 路由执行。
func TestDeviceMCPBridge(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	local := mcp.NewServer(&mcp.Implementation{Name: "notes", Version: "1"}, nil)
	local.AddTool(&mcp.Tool{Name: "read_note", InputSchema: json.RawMessage(`{"type":"object"}`), Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "本机笔记"}}}, nil
		})
	ct, stp := mcp.NewInMemoryTransports()
	if _, err := local.Connect(ctx, stp, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "node", Version: "1"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()
	caps, err := nodesdk.MCPCapabilities(ctx, "notes", cs, nil)
	if err != nil {
		t.Fatal(err)
	}

	e := setup(t)
	connected := make(chan struct{}, 1)
	c := nodesdk.NewClient(nodesdk.Config{
		URL: "ws" + strings.TrimPrefix(e.srv.URL, "http") + "/v2/nodes/connect", NodeID: "node-mcp",
		TokenSource: userToken, Label: "laptop", Controlled: e.controlledNode("node-mcp"), Kind: "desktop", Executor: nodesdk.NewExecutor(nodesdk.NewMemLedger(), caps...),
		OnConnected: func(string) { connected <- struct{}{} },
	})
	go func() { _ = c.Run(ctx) }()
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		t.Fatal("node did not connect")
	}
	sid := e.newSession()
	e.do(http.MethodPost, "/v2/sessions/"+sid+"/inputs", map[string]string{"text": "call laptop__notes_read_note"}, nil)
	e.until(sid, func(v sessionView) bool { return e.lastExecDoneWithOutput(sid, v) })
	if got := e.lastAssistantText(sid); got != "done: 本机笔记" {
		t.Fatalf("assistant = %q", got)
	}
}
