package mcpcap

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func TestConnectorInvokeControlled(t *testing.T) {
	ctx := t.Context()
	var calls atomic.Int32
	backend := mcp.NewServer(&mcp.Implementation{Name: "crm", Version: "1"}, nil)
	for _, name := range []string{"write", "delete", "read"} {
		backend.AddTool(&mcp.Tool{Name: name, InputSchema: json.RawMessage(`{"type":"object"}`), Annotations: &mcp.ToolAnnotations{ReadOnlyHint: name == "read", DestructiveHint: proto.Bool(name == "delete")}},
			func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				calls.Add(1)
				if req.Params.Meta["yanshi/session"] != "session" || req.Params.Meta["yanshi/end_user"] != "user" || req.Params.Name != "write" || string(req.Params.Arguments) != `{"n":1}` {
					t.Errorf("unexpected invocation %+v", req.Params)
				}
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil
			})
	}
	upstream := httptest.NewTestServer(t, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return backend }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}))
	client := upstream.Client()
	s := Server{Name: "crm", BusinessLine: "biz", URL: upstream.URL, Timeout: 5 * time.Second}
	s.Tools.NoApproval = []string{"*"}
	s.Tools.TaintGated = []string{"write"}
	c := &Connector{Servers: []Server{s}, HTTPClient: client}
	t.Cleanup(c.Close)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	list, err := c.Tools(ctx, "biz", []string{"crm/*"})
	must(err)
	byName := map[string]capability.Tool{}
	for _, tool := range list {
		byName[tool.Spec.Name] = tool
	}
	// 让启动窗口结束时间早于系统时间，但派发截止时间仍在未来。误用启动窗口作为调用截止时间会导致成功用例超时。
	clk := clock.NewFake(time.Now().Add(-40 * time.Second).Truncate(time.Second))
	keys, err := auth.NewKernelKeyring(clk, 0)
	must(err)
	must(keys.GenerateKey(auth.PurposeExecutionProof, "biz", "worker"))
	checks := 0
	deny := false
	cfg, err := NewLocalControlledConfig(keys.JWKS(), clk.Now, func(_ context.Context, r *v2.ExecutionCheckRequest, caller service.ExecutionCaller) (*v2.ExecutionCheckResponse, error) {
		checks++
		if caller.Kind != service.CallerAdapter || !caller.Unrestricted {
			t.Fatal("wrong caller")
		}
		return &v2.ExecutionCheckResponse{RequestId: r.RequestId, RevocationEpoch: 1, Authorized: !deny, ValidUntil: timestamppb.New(clk.Now().Add(time.Second))}, nil
	})
	must(err)
	// 负例也用受信私钥签发，确保接收端独立核对免审条件。
	issue := func(name string, labels ...string) *v2.ControlledDispatch {
		t.Helper()
		spec := EffectSpec(byName[ToolName("crm", name)])
		now := clk.Now()
		params := []byte(`{"n":1}`)
		digest, err := jcs.ParamsSHA256(params)
		must(err)
		projection := &v2.SafetyProjection{Recipient: s.Name, PayloadSha256: digest}
		digests, err := adapter.ComputeDigestBinding(adapter.CommandInput{SessionID: "session", EffectID: "effect", CapabilityID: spec.CapabilityId, Recipient: s.Name, Projection: projection, ParamsJSON: params})
		must(err)
		hash, err := auth.ComputeDataLabelsSHA256(labels)
		must(err)
		b := auth.ExecutionProofBinding{ProtocolVersion: 1, Audience: effect.CapabilityAdapterID, AdapterID: effect.CapabilityAdapterID,
			SessionID: "session", ExecID: "exec", EffectID: "effect", BusinessLine: "biz", EndUser: "user", SessionSeq: 8, ReceiverID: capname.MCPReceiverID(s.Name),
			Recipient: s.Name, Operation: spec.CapabilityId, Resource: "ticket", CapabilityID: spec.CapabilityId, CapabilityVersion: spec.CapabilityVersion,
			PolicyVersion: "v1", CanonicalizerVersion: "jcs", ParamsSHA256: digest, ProjectionSHA256: digests.ProjectionSHA256, DataLabelsSHA256: hash,
			DispatchEpoch: 1, DeliveryNo: 1, RevocationEpoch: 1, Deadline: now.Add(time.Minute)}
		proof, err := keys.SignExecutionProof("biz", b, auth.KernelTokenLifetime{IssuedAt: now, ExpiresAt: now.Add(30 * time.Second), JTI: "proof"})
		must(err)
		return &v2.ControlledDispatch{ProtocolVersion: 1,
			Request: &v2.DispatchRequest{EffectId: b.EffectID, DispatchEpoch: 1, DeliveryNo: 1, CapabilityId: b.CapabilityID, CapabilityVersion: b.CapabilityVersion, Deadline: timestamppb.New(b.Deadline), ParamsSha256: digest},
			Command: &v2.BoundCommand{SessionId: b.SessionID, ExecId: b.ExecID, SessionSeq: b.SessionSeq, BusinessLine: b.BusinessLine, EndUser: b.EndUser, AdapterId: b.AdapterID, ReceiverId: b.ReceiverID,
				Recipient: b.Recipient, Operation: b.Operation, Resource: b.Resource, CanonicalizerVersion: "jcs", PolicyVersion: "v1", DataLabels: labels, ProjectionSha256: b.ProjectionSHA256,
				Payload: &v2.BoundCommand_Json{Json: &v2.JsonCommand{ParamsJson: params, SafetyProjection: projection}}},
			Authorization: &v2.Authorization{ExecutionProof: proof, RevocationEpoch: 1, Approval: &v2.Authorization_Exempt{Exempt: &v2.ExemptExecution{}}}}
	}
	d := issue("write")
	if _, err := c.InvokeControlled(ctx, d); !errors.Is(err, ErrControlledDispatchRequired) {
		t.Fatal(err)
	}
	c.Controlled = cfg
	write := byName["mcp_crm__write"].Local
	read := byName["mcp_crm__read"].Local
	for _, tool := range []capability.Capability{write, read} {
		if _, err := tool.Invoke(ctx, capability.Invocation{}); !errors.Is(err, ErrControlledDispatchRequired) {
			t.Fatal(err)
		}
	}
	cfg.AllowLegacyReadOnly = true
	if _, err := write.(capability.ResultInvoker).InvokeResult(ctx, capability.Invocation{}); !errors.Is(err, ErrControlledDispatchRequired) {
		t.Fatal(err)
	}
	reject := func(t *testing.T, bad *v2.ControlledDispatch) {
		t.Helper()
		if _, err := c.InvokeControlled(ctx, bad); !errors.Is(err, ErrControlledDispatchRejected) {
			t.Fatalf("expected rejection, got %v", err)
		}
	}
	for name, mutate := range map[string]func(*v2.ControlledDispatch){
		"missing proof": func(d *v2.ControlledDispatch) { d.Authorization.ExecutionProof = "" },
		"bad proof":     func(d *v2.ControlledDispatch) { d.Authorization.ExecutionProof = "invalid" },
		"server":        func(d *v2.ControlledDispatch) { d.Command.ReceiverId = "mcp:other" },
		"tool":          func(d *v2.ControlledDispatch) { d.Request.CapabilityId = "mcp_crm__read" },
		"version":       func(d *v2.ControlledDispatch) { d.Request.CapabilityVersion = "old" },
		"recipient":     func(d *v2.ControlledDispatch) { d.Command.Recipient = "other" },
		"business line": func(d *v2.ControlledDispatch) { d.Command.BusinessLine = "other" },
		"arguments":     func(d *v2.ControlledDispatch) { d.Command.GetJson().ParamsJson = []byte(`{"n":2}`) },
		"deadline":      func(d *v2.ControlledDispatch) { d.Request.Deadline = timestamppb.New(clk.Now().Add(-time.Second)) },
	} {
		t.Run(name, func(t *testing.T) { bad := proto.CloneOf(d); mutate(bad); reject(t, bad) })
	}
	reject(t, issue("write", policy.UntrustedExternal))
	reject(t, issue("write", "sensitivity:medical"))
	reject(t, issue("write", "malformed"))
	reject(t, issue("read", "sensitivity:medical", policy.UntrustedExternal))
	reject(t, issue("delete"))
	stripped := issue("write", policy.UntrustedExternal)
	stripped.Command.DataLabels = nil
	reject(t, stripped)
	c.Servers = append(c.Servers, s)
	reject(t, d)
	c.Servers = c.Servers[:1]
	c.Servers[0].Tools.Allow = []string{"read"}
	reject(t, d)
	c.Servers[0] = s
	clk.Advance(31 * time.Second)
	reject(t, d)
	if checks != 0 || calls.Load() != 0 {
		t.Fatalf("invalid dispatch reached checker or upstream: %d/%d", checks, calls.Load())
	}
	d = issue("write")
	deny = true
	reject(t, d)
	deny = false
	if calls.Load() != 0 {
		t.Fatal("executed despite denial")
	}
	// 已在线放行后，解析页选项耗尽启动窗口也不能发送。
	c.Servers[0].AttestsSpeakers = true
	c.PageOptions = func(int) any { clk.Advance(time.Second); return true }
	reject(t, d)
	if calls.Load() != 0 {
		t.Fatal("started outside check window")
	}
	c.Servers[0] = s
	cfg.Deduper = adapter.NewMemDeduper(clk.Now, 0)
	if _, err := write.(capability.ControlledInvoker).InvokeControlled(ctx, d); err != nil {
		t.Fatal(err)
	}
	if _, err := c.InvokeControlled(ctx, d); !errors.Is(err, adapter.ErrReplayConflict) {
		t.Fatal(err)
	}
	if calls.Load() != 1 || checks != 4 {
		t.Fatalf("calls=%d checks=%d", calls.Load(), checks)
	}
}
