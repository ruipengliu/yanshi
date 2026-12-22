package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	l1capture "yanshi/internal/agent/capture"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/ids"
	"yanshi/internal/live"
	"yanshi/internal/mcpcap"
	"yanshi/internal/model"
	"yanshi/internal/policy"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

// 验证真实 MCP 到 Worker 的登记边界；未登记的页仍是普通外部结果。
func TestMCPPageWrittenByWorker(t *testing.T) {
	for _, tc := range []struct {
		name     string
		declared bool
		value    any
		want     bool
	}{
		{"accepted", true, map[string]string{"kind": "empty"}, true},
		{"undeclared", false, map[string]string{"kind": "empty"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			srv := mcp.NewServer(&mcp.Implementation{Name: "ack", Version: "1"}, nil)
			srv.AddTool(&mcp.Tool{Name: "save", InputSchema: json.RawMessage(`{"type":"object"}`), Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
				func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					res := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "已保存"}}}
					res.Meta = mcp.Meta{"yanshi/page": tc.value}
					return res, nil
				})
			hs := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
			defer hs.Close()
			connector := &mcpcap.Connector{PageOptions: l1capture.MCPPageOptions, Servers: []mcpcap.Server{{Name: "ack", BusinessLine: "bl", URL: hs.URL, Timeout: time.Second, AttestsSpeakers: tc.declared}}}
			defer connector.Close()
			clk := clock.NewFake(time.Date(2026, 10, 23, 0, 0, 0, 0, time.UTC))
			agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "test", Version: "1", Model: "test/m", Capabilities: []string{"mcp:ack/*"}})
			if err != nil {
				t.Fatal(err)
			}
			gw := model.NewGateway()
			gw.Register("test", toolCallOnce{tool: "mcp_ack__save", args: `{}`})
			core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, IDs: ids.Sequential, Agents: agents, Model: gw, MCP: connector})
			st := &session.State{SessionID: "ses_v1_000_000_s"}
			if err := core.Store.Commit(ctx, st,
				&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Agent: &v1.AgentRef{Name: "test", Version: "1"}}}},
				&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "r", Input: model.TextBlocks("整理")}}}); err != nil {
				t.Fatal(err)
			}
			if err := core.Stores.Queue.Enqueue(ctx, "ses_v1_000_000_s", workqueue.Class{}); err != nil {
				t.Fatal(err)
			}
			w := runtime.New(core.WorkerConfig("w", workqueue.Pool{}, nil))
			for range 12 {
				if _, err := w.Step(ctx); err != nil {
					t.Fatal(err)
				}
			}
			events, err := eventlog.ReadAll(ctx, core.Store.Log, "ses_v1_000_000_s", 0)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, e := range events {
				if res := e.GetToolResult(); res != nil {
					found = true
					wantText := "已保存"
					if tc.want {
						wantText = "（已读完：之后没有更多旁听）"
					}
					if res.GetIsError() || res.GetAttested() != tc.want || model.Text(res.GetContent()) != wantText {
						t.Fatalf("result = %v", res)
					}
				}
			}
			projected, err := session.Reduce(events)
			if err != nil {
				t.Fatal(err)
			}
			external := false
			for _, p := range projected.Pieces() {
				if p.From == session.FromExternal {
					external = true
				}
			}
			if external == tc.want {
				t.Fatal("incorrect page provenance")
			}
			if !found {
				t.Fatal("no tool result")
			}
		})
	}
}

// toolCallOnce 先调用一次工具，看到工具结果后结束 Run。
type toolCallOnce struct{ tool, args string }

func (m toolCallOnce) Generate(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
	for _, msg := range req.Messages {
		if msg.Role == model.RoleTool {
			return &model.Response{Content: model.TextBlocks("好")}, nil
		}
	}
	return &model.Response{ToolCalls: []*v1.ToolCall{{CallId: "c", Capability: m.tool, ArgumentsJson: m.args}}}, nil
}

func TestA2ALabelAllowsMCPPaginationAndStreaming(t *testing.T) {
	ctx := t.Context()
	server := mcp.NewServer(&mcp.Implementation{Name: "capture", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "read", InputSchema: json.RawMessage(`{"type":"object","properties":{"next":{"type":"boolean"}}}`),
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct{ Next bool }
		if err := json.Unmarshal(req.Params.Arguments, &args); err != nil {
			return nil, err
		}
		raw := json.RawMessage(`{"kind":"page","span":"20.0","segments":[{"ref":"20.0","speaker":"other","speaker_key":"other","text":"第一页"}]}`)
		if args.Next {
			raw = json.RawMessage(`{"kind":"page","span":"20.0","cont":true,"done":true,"segments":[{"ref":"20.1","speaker":"wearer","text":"第二页"}]}`)
		}
		return &mcp.CallToolResult{Meta: mcp.Meta{"yanshi/page": raw}}, nil
	})
	server.AddTool(&mcp.Tool{Name: "status", InputSchema: json.RawMessage(`{"type":"object"}`),
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "tool available"}}}, nil
	})
	hs := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	defer hs.Close()
	connector := &mcpcap.Connector{PageOptions: l1capture.MCPPageOptions, Servers: []mcpcap.Server{{Name: "capture", BusinessLine: "bl",
		URL: hs.URL, Timeout: time.Second, AttestsSpeakers: true}}}
	defer connector.Close()
	clk := clock.NewFake(time.Unix(1000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "test", Version: "1", Model: "test/any", Capabilities: []string{"mcp:capture/*"}})
	if err != nil {
		t.Fatal(err)
	}
	mdl := &scriptedSequenceModel{
		resps: []*model.Response{
			{ToolCalls: []*v1.ToolCall{{Capability: "mcp_capture__read", ArgumentsJson: `{}`}}},
			{ToolCalls: []*v1.ToolCall{{Capability: "mcp_capture__read", ArgumentsJson: `{"next":true}`}}},
			{ToolCalls: []*v1.ToolCall{{Capability: "mcp_capture__status", ArgumentsJson: `{}`}}},
			{Content: model.TextBlocks("done")},
		},
		steps: [][]model.Delta{nil, nil, nil, {{Text: "streamed"}}},
	}
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, Agents: agents, Model: mdl, MCP: connector})
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "test"})
	if err != nil {
		t.Fatal(err)
	}
	stream := &recordedLive{}
	cfg := core.WorkerConfig("w", workqueue.Pool{}, nil)
	cfg.Live = stream
	st := runWithMemoryDisclosure(t, core, runtime.New(cfg), sid)
	var pages []string
	otherTool := false
	for _, event := range st.History {
		res := event.GetToolResult()
		if res == nil {
			continue
		}
		if res.GetIsError() {
			t.Fatalf("unexpected tool error: %v", res)
		}
		if res.GetAttested() {
			for _, block := range res.GetContent() {
				if capture := block.GetCapture(); capture != nil {
					pages = append(pages, capture.GetRef())
				}
			}
		} else if model.Text(res.GetContent()) == "tool available" {
			otherTool = true
		}
	}
	if !slices.Equal(pages, []string{"20.0", "20.1"}) || !otherTool {
		t.Fatalf("pagination or MCP tool skipped: pages=%v tool=%t", pages, otherTool)
	}
	if !slices.ContainsFunc(stream.deltas, func(d live.Delta) bool { return d.Text == "streamed" }) {
		t.Fatal("A2A-only label buffered the reply stream")
	}
	req := st.DisclosureRequest(policy.ExitThirdPartyA2A, "peer")
	req.AllowedLabels = []string{policy.NoThirdPartyA2A, policy.UntrustedExternal}
	req.ExplicitApproved, req.ApprovalExpiresAt = true, clk.Now().Add(time.Minute)
	if _, err := core.Service.Policy.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("A2A after MCP reads: %v", err)
	}
}
