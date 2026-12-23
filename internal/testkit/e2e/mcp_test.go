package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	adaptermcp "github.com/ruipengliu/yanshi/internal/extensions/mcp"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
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
	testMCPTaint(t, false)
}

func TestRemoteMCPHTTPAdapterTaintGatedApproval(t *testing.T) {
	t.Parallel()
	testMCPTaint(t, true)
}

// 在真实投递尚未消费时探测篡改，避免重放拒绝掩盖绑定检查缺失。
type probeSource struct {
	capability.MCPSource
	approved chan *v2.ControlledDispatch
	resume   chan struct{}
}

func (p *probeSource) Tools(ctx context.Context, line string, patterns []string) ([]capability.Tool, error) {
	tools, err := p.MCPSource.Tools(ctx, line, patterns)
	for i, tool := range tools {
		if tool.Spec.Name == "mcp_crm__create_ticket" {
			tools[i].Local = probeTicket{tool.Local, tool.Local.(capability.ApprovalSummarizer), p}
		}
	}
	return tools, err
}

type probeTicket struct {
	capability.Capability
	capability.ApprovalSummarizer
	probe *probeSource
}

func (t probeTicket) InvokeControlled(ctx context.Context, d *v2.ControlledDispatch) (capability.Result, error) {
	if d.Authorization.GetApproved() != nil {
		select {
		case t.probe.approved <- proto.CloneOf(d):
		case <-ctx.Done():
			return capability.Result{}, ctx.Err()
		}
		select {
		case <-t.probe.resume:
		case <-ctx.Done():
			return capability.Result{}, ctx.Err()
		}
	}
	return t.Capability.(capability.ControlledInvoker).InvokeControlled(ctx, d)
}

func (p *probeSource) checkTampering(t *testing.T, keys *auth.KernelKeyring, reject func(*testing.T, *v2.ControlledDispatch)) {
	t.Helper()
	defer close(p.resume)
	var original *v2.ControlledDispatch
	select {
	case original = <-p.approved:
	case <-time.After(5 * time.Second):
		t.Fatal("missing controlled ticket")
	}
	if !slices.Contains(original.Command.DataLabels, policy.UntrustedExternal) {
		t.Fatal("search result did not taint write")
	}
	for _, change := range []string{"tainted exempt", "stripped exempt", "signed stripped exempt", "expired", "cross line", "swapped tool"} {
		t.Run(change, func(t *testing.T) {
			d := proto.CloneOf(original)
			switch change {
			case "tainted exempt", "stripped exempt", "signed stripped exempt":
				d.Authorization.Approval = &v2.Authorization_Exempt{Exempt: &v2.ExemptExecution{}}
				if change != "tainted exempt" {
					d.Command.DataLabels = nil
				}
				if change == "signed stripped exempt" {
					signMCPExemption(t, keys, d)
				}
			case "expired":
				d.Request.Deadline = timestamppb.New(time.Now().Add(-time.Minute))
			case "cross line":
				d.Command.BusinessLine = "other"
			case "swapped tool":
				d.Request.CapabilityId = "mcp_crm__search_customer"
			}
			reject(t, d)
		})
	}
}

// 模拟持有执行私钥的 Worker 错签免审。签名与收到的无标签命令匹配，只有权威账本能发现原审批要求。
func signMCPExemption(t *testing.T, keys *auth.KernelKeyring, d *v2.ControlledDispatch) {
	t.Helper()
	c, r := d.Command, d.Request
	hash, err := auth.ComputeDataLabelsSHA256(c.DataLabels)
	executionMust(t, err)
	b := auth.ExecutionProofBinding{
		ProtocolVersion: d.ProtocolVersion, Audience: c.AdapterId, AdapterID: c.AdapterId, ReceiverID: c.ReceiverId,
		BusinessLine: c.BusinessLine, EndUser: c.EndUser, SessionID: c.SessionId, SessionSeq: c.SessionSeq, ExecID: c.ExecId,
		Recipient: c.Recipient, Operation: c.Operation, Resource: c.Resource, CanonicalizerVersion: c.CanonicalizerVersion,
		PolicyVersion: c.PolicyVersion, ProjectionSHA256: c.ProjectionSha256, DataLabelsSHA256: hash,
		EffectID: r.EffectId, CapabilityID: r.CapabilityId, CapabilityVersion: r.CapabilityVersion, ParamsSHA256: r.ParamsSha256,
		Deadline: r.Deadline.AsTime(), DeliveryNo: r.DeliveryNo, DispatchEpoch: r.DispatchEpoch, RevocationEpoch: d.Authorization.RevocationEpoch,
	}
	now := time.Now()
	d.Authorization.ExecutionProof, err = keys.SignExecutionProof(c.BusinessLine, b, auth.KernelTokenLifetime{JTI: "misissued", IssuedAt: now, ExpiresAt: now.Add(30 * time.Second)})
	executionMust(t, err)
	if _, err := keys.VerifyExecutionProof(d.Authorization.ExecutionProof, c.BusinessLine, b); err != nil {
		t.Fatal(err)
	}
}

func testMCPTaint(t *testing.T, remote bool) {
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
	const token = "mcp-worker"
	var adapterServer *httptest.Server
	if remote {
		adapterServer = httptest.NewUnstartedServer(adaptermcp.Handler{Source: conn, Token: token, RequireControlled: true})
		source, err := adaptermcp.NewRemoteSource("http://"+adapterServer.Listener.Addr().String(), token, nil)
		executionMust(t, err)
		st.mcp = source
	}
	probe := &probeSource{approved: make(chan *v2.ControlledDispatch, 1), resume: make(chan struct{})}
	st.wrapMCP = func(source capability.MCPSource) capability.MCPSource { probe.MCPSource = source; return probe }
	api := instance(t, st, 2, true)
	post := func(t *testing.T, server *httptest.Server, path string, body []byte) {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/v2/adapter/mcp/"+path, bytes.NewReader(body))
		executionMust(t, err)
		r.Header.Set("X-Yanshi-Adapter-Token", token)
		r.Header.Set("Content-Type", "application/json")
		resp, err := server.Client().Do(r)
		executionMust(t, err)
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("%s returned %d", path, resp.StatusCode)
		}
	}
	if remote {
		public, err := json.Marshal(st.keys.JWKS())
		executionMust(t, err)
		var set adapter.JWKS
		executionMust(t, json.Unmarshal(public, &set))
		v, err := adapter.NewVerifierFromJWKS(time.Now, 0, set)
		executionMust(t, err)
		serviceToken, err := blKey.Sign("yanshi", "", time.Hour, time.Now())
		executionMust(t, err)
		checker, err := adapter.NewHTTPExecutionChecker(api.URL, serviceToken, api.Client())
		executionMust(t, err)
		conn.Controlled = &mcpcap.ControlledConfig{Verifier: v, ExecutionVerifier: v, Checker: checker, Deduper: adapter.NewMemDeduper(time.Now, 0), AllowLegacyReadOnly: true}
		adapterServer.Start()
		t.Cleanup(adapterServer.Close)
		legacy := httptest.NewServer(adaptermcp.Handler{Source: conn, Token: token})
		t.Cleanup(legacy.Close)
		post(t, legacy, "invoke", []byte(`{"business_line":"bl","server":"crm","tool":"create_ticket","arguments":"{}"}`))
		post(t, adapterServer, "invoke", []byte(`{"business_line":"bl","server":"crm","tool":"search_customer","arguments":"{}"}`))
		if searches.Load() != 0 || tickets.Load() != 0 {
			t.Fatal("bare invoke reached upstream")
		}
	}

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
				if tc.approve {
					probe.checkTampering(t, st.keys, func(t *testing.T, d *v2.ControlledDispatch) {
						if remote {
							body, err := protojson.Marshal(d)
							executionMust(t, err)
							post(t, adapterServer, "controlled-dispatch", body)
						} else if _, err := conn.InvokeControlled(t.Context(), d); !errors.Is(err, mcpcap.ErrControlledDispatchRejected) {
							t.Fatalf("unexpected rejection: %v", err)
						}
						if tickets.Load() != beforeTickets || searches.Load() != beforeSearches+1 {
							t.Fatal("tampering reached upstream")
						}
					})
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
