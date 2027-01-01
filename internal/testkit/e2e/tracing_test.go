package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/wsgateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// 标记只出现在业务正文、用户身份和外部错误中。即使检测失败也不输出原始采样。
const privateMarker = "sensitive-e2e-fixture"

// 同一条追踪同时写入进程内记录与结构化日志，角色退出后统一核对每条 Span 的零 PII 隐私不变量。
func captureTelemetry(t *testing.T, wantLog string) (*tracing.Tracer, *tracing.Recorder, *slog.Logger) {
	t.Helper()
	var logs bytes.Buffer
	sink := slog.NewJSONHandler(&logs, nil)
	recorder := &tracing.Recorder{Handler: slog.DiscardHandler}
	t.Cleanup(func() {
		if logs.Len() == 0 || !bytes.Contains(logs.Bytes(), []byte(wantLog)) {
			t.Error("missing expected structured log")
		}
		checkTelemetryPrivacy(t, recorder.Records(), logs.Bytes())
	})
	tracer := tracing.New(slog.New(slog.NewMultiHandler(recorder, sink)))
	return tracer, recorder, slog.New(sink)
}

func checkTelemetryPrivacy(t *testing.T, records []slog.Record, logs []byte) {
	t.Helper()
	var spans bytes.Buffer
	dst := slog.NewJSONHandler(&spans, nil)
	for _, r := range records {
		if err := dst.Handle(t.Context(), r); err != nil {
			t.Fatal(err)
		}
	}
	scrape := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(scrape, httptest.NewRequest("GET", "/metrics", nil))
	if len(records) == 0 || scrape.Code != http.StatusOK || !bytes.Contains(scrape.Body.Bytes(), []byte("yanshi_")) {
		t.Fatal("missing spans or metrics")
	}
	for source, data := range map[string][]byte{"spans": spans.Bytes(), "logs": logs, "metrics": scrape.Body.Bytes()} {
		if bytes.Contains(data, []byte(privateMarker)) {
			t.Errorf("%s exposed a private field", source)
		}
	}
}

func TestTracingAcrossRoles(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	clk := clock.Real{}
	keys, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.GenerateKey(auth.PurposeStepToken, "bl", "bl-step"); err != nil {
		t.Fatal(err)
	}
	ep := target.DeciderEndpoint{URL: "http://trace.decider.local", GuaranteeTier: decider.TierL0Mediated, Timeout: 10 * time.Second}
	targets, err := target.NewRegistry(
		&target.Target{
			BusinessLine: "bl",
			ID:           "parent",
			Version:      "1",
			Decider:      ep,
			Capabilities: []string{"device:*", "agent:helper", "local_note"},
		},
		&target.Target{
			BusinessLine: "bl",
			ID:           "helper",
			Version:      "1",
			Decider:      ep,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	tracer, recorder, logger := captureTelemetry(t, "node connected")
	stores := wiring.Memory(clk)
	localCap := capability.Func{
		S: capability.Spec{Name: "local_note", ReadOnly: true, Risk: v1.Risk_RISK_LOW},
		Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
			return textBlocks("local ok " + privateMarker), nil
		},
	}

	var gwCore *wiring.Kernel
	dec := &traceDecider{
		kernel: func() *wiring.Kernel { return gwCore },
	}
	hc := &http.Client{Transport: dec}
	opts := wiring.Options{
		Clock:      clk,
		Targets:    targets,
		HTTPClient: hc,
		Blobs:      artifact.NewMemBlobs(),
		Local:      []capability.Capability{localCap},
		Security: wiring.SecurityOptions{
			NodeAuth:       node.InsecureDevAuth{},
			KernelKeys:     keys,
			ExternalPolicy: allowRelayPolicy("bl"),
		},
		Limits:        wiring.LimitOptions{DefaultTimeout: time.Minute},
		Observability: wiring.ObservabilityOptions{Tracer: tracer, Logger: logger},
	}
	gwCore = wiring.New(stores, opts)
	worker := runtime.New(wiring.New(stores, opts).WorkerConfig("worker-only", workqueue.Pool{}, nil))

	var roles sync.WaitGroup
	roles.Go(func() { worker.Run(ctx) })
	defer func() { cancel(); roles.Wait() }()

	listener := &traceListener{pending: make(chan net.Conn), closed: make(chan struct{})}
	ws := &wsgateway.Gateway{Hub: gwCore.Hub}
	server := &httptest.Server{Listener: listener, Config: &http.Server{Handler: ws}}
	server.Start()
	defer server.Close()
	defer ws.Shutdown()
	transport := &http.Transport{DialContext: listener.dial}
	defer transport.CloseIdleConnections()
	dial := func() *websocket.Conn {
		t.Helper()
		conn, _, err := websocket.Dial(ctx, "ws://gateway/v1/connect", &websocket.DialOptions{
			HTTPClient: &http.Client{Transport: transport},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.CloseNow() })
		writeTraceNode(ctx, t, conn, &v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: &v1.Hello{
			NodeId: "device", Label: "phone", BusinessLine: "bl", EndUser: privateMarker,
			Capabilities: []*v1.CapabilitySpec{{Name: "probe", Idempotent: true, Risk: v1.Risk_RISK_LOW}},
		}}})
		if msg := readTraceNode(ctx, t, conn); msg.GetWelcome() == nil {
			t.Fatalf("expected Welcome, got %v", msg)
		}
		return conn
	}
	device := dial()
	sid, err := gwCore.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: privateMarker, TargetID: "parent"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := gwCore.Service.Submit(ctx, sid, textBlocks("trace-all "+privateMarker))
	if err != nil {
		t.Fatal(err)
	}
	first := readTraceNode(ctx, t, device).GetInvoke()
	if first.GetExecId() != res.ExecID || first.GetSessionId() != sid {
		t.Fatalf("first Invoke = %v", first)
	}
	traceID := tracing.TraceID(res.ExecID)
	awaitTrace(ctx, t, recorder, traceID, "node.deliver", "")
	_ = device.CloseNow()
	device = dial()
	replay := readTraceNode(ctx, t, device).GetInvoke()
	if !proto.Equal(first, replay) {
		t.Fatalf("redelivered Invoke = %v, want %v", replay, first)
	}
	writeTraceNode(ctx, t, device, &v1.NodeMessage{Msg: &v1.NodeMessage_Result{Result: &v1.InvokeResult{
		CallId: replay.GetCallId(), Content: textBlocks("device result " + privateMarker),
	}}})
	for {
		if msg := readTraceNode(ctx, t, device); msg.GetResultAck().GetCallId() == first.GetCallId() {
			break
		}
	}
	defer device.CloseNow()

	opened := awaitTrace(ctx, t, recorder, traceID, "interaction.open", "")
	intID := traceFields(opened[len(opened)-1])[tracing.FieldEffectID].String()
	if err := gwCore.Service.RespondInteraction(ctx, sid, service.InteractionResponse{
		EffectID: intID, Version: 1, ResponseID: "r-trace", Responder: privateMarker, ResponseSHA256: strings.Repeat("a", 64),
	}); err != nil {
		t.Fatal(err)
	}
	// 等执行完成。
	var st *session.State
	for {
		st, err = gwCore.Service.Load(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		if ex := st.Executions.Get(res.ExecID); ex != nil && ex.Status == session.ExecutionDone {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("parent execution did not complete: %v", st.Executions.Get(res.ExecID))
		case <-time.After(5 * time.Millisecond):
		}
	}
	checkRoleTraceV2(t, recorder.Records(), sid, res.ExecID, traceID)
}

type traceDecider struct {
	kernel func() *wiring.Kernel
}

func (d *traceDecider) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	mux := v2DecideMux(d.decide)
	mux.ServeHTTP(w, r)
	return w.Result(), nil
}

func (d *traceDecider) decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	prop := &v1.Proposal{
		ProposalId:       fmt.Sprintf("trace-%s-%d", req.GetExecId(), req.GetStateRev()),
		ExecId:           req.GetExecId(),
		ExecEpoch:        req.GetExecEpoch(),
		ExpectedStateRev: req.GetStateRev(),
		ConsumedSeq:      req.GetFactsThrough(),
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	}
	k := d.kernel()
	st, err := k.Store.Load(ctx, req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if st.Target.GetTargetId() == "helper" {
		return e2eOutputProposal(prop, st.Created.GetEndUser(), req.GetSessionId(), "helper done "+privateMarker, nil)
	}
	if req.GetStateRev() > 0 {
		return e2eOutputProposal(prop, st.Created.GetEndUser(), req.GetSessionId(), "trace done "+privateMarker, nil)
	}

	tgt, err := k.Options().Targets.Resolve(st.Created.GetBusinessLine(), st.Target.GetTargetId(), st.Target.GetVersion())
	if err != nil {
		return nil, err
	}
	tools, err := authority.DispatchableExecutionTools(ctx, k.Catalog, st, tgt, k.Service.CurrentCapabilityScope)
	if err != nil {
		return nil, err
	}
	capIntent := func(intentID, name, rawArgs string) *v1.EffectIntent {
		var ver, recipient string
		for _, tool := range tools {
			if tool.Spec.Name == name || strings.EqualFold(tool.Spec.Name, name) {
				name = tool.Spec.Name
				ver = capability.ToolVersion(tool).GetCapabilityVersion()
				recipient = tool.NodeID
				if recipient == "" {
					recipient = name
				}
				break
			}
		}
		args := json.RawMessage(rawArgs)
		digest, _ := jcs.ParamsSHA256(args)
		return &v1.EffectIntent{
			IntentId: intentID, Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY,
			CapabilityId: name, CapabilityVersion: ver,
			Recipient: recipient, Resource: "cap://" + name, ParamsJson: args,
			SafetyProjection: &v1.SafetyProjection{Recipient: recipient, PayloadSha256: digest},
		}
	}
	childArgs := json.RawMessage(`{"task":"echo"}`)
	childDigest, _ := jcs.ParamsSHA256(childArgs)
	intArgs := json.RawMessage(`{"question":"` + privateMarker + `"}`)
	intDigest, _ := jcs.ParamsSHA256(intArgs)
	endUser := st.Created.GetEndUser()
	prop.Control = &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
	prop.Intents = []*v1.EffectIntent{
		capIntent("n1", "phone__probe", `{}`),
		{
			IntentId: "d1", Kind: v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION,
			CapabilityId: "child_execution", CapabilityVersion: "v1",
			Recipient: "helper", Resource: "helper", ParamsJson: childArgs,
			SafetyProjection: &v1.SafetyProjection{Recipient: "helper", PayloadSha256: childDigest},
		},
		capIntent("l1", "local_note", `{}`),
		{
			IntentId: "i1", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
			CapabilityId: "interaction", CapabilityVersion: "v1",
			Recipient: endUser, Resource: "interaction://user", ParamsJson: intArgs,
			SafetyProjection: &v1.SafetyProjection{Recipient: endUser, PayloadSha256: intDigest, Texts: []string{privateMarker}},
		},
	}
	return prop, nil
}

func awaitTrace(ctx context.Context, t *testing.T, recorder *tracing.Recorder, traceID, name, kind string) []slog.Record {
	t.Helper()
	for {
		records := recorder.Records()
		for i, rec := range records {
			f := traceFields(rec)
			if f[tracing.FieldName].String() == name && f[tracing.FieldTraceID].String() == traceID &&
				(kind == "" || f[tracing.FieldKind].String() == kind) {
				return records[:i+1]
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("missing span %s in trace %s, spans = %v", name, traceID, records)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func checkRoleTraceV2(t *testing.T, records []slog.Record, sid, execID, traceID string) {
	t.Helper()
	type key struct{ name, kind string }
	want := map[key]bool{
		{"exec.submit", ""}:           true,
		{"queue.claim", ""}:           true,
		{"exec.attempt", ""}:          true,
		{"proposal.commit", ""}:       true,
		{"effect.dispatch", ""}:       true,
		{"node.deliver", ""}:          true,
		{"tool.result", "node"}:       true,
		{"tool.result", "delegation"}: true,
		{"interaction.open", ""}:      true,
		{"interaction.respond", ""}:   true,
	}
	seen := make(map[key]int)
	var childTrace, childResultLink string
	for _, rec := range records {
		f := traceFields(rec)
		k := key{name: f[tracing.FieldName].String()}
		if kind, ok := f[tracing.FieldKind]; ok {
			k.kind = kind.String()
		}
		gotTrace := f[tracing.FieldTraceID].String()
		if k.name == "exec.submit" && f[tracing.FieldLinkTraceID].String() == traceID {
			childTrace = gotTrace
		}
		if k.name == "queue.claim" {
			if f[tracing.FieldSession].String() != sid {
				continue
			}
		} else if gotTrace != traceID {
			continue
		} else if f[tracing.FieldSession].String() != sid {
			t.Fatalf("wrong session for span %v", f)
		} else if run := f[tracing.FieldExec].String(); run != "" && run != execID {
			t.Fatalf("wrong exec for span %v", f)
		}
		seen[k]++
		if k.name == "tool.result" && k.kind == "delegation" {
			childResultLink = f[tracing.FieldLinkTraceID].String()
		}
	}
	for k := range want {
		if seen[k] == 0 {
			t.Errorf("missing span %v in trace %s", k, traceID)
		}
	}
	if seen[key{"node.deliver", ""}] != 2 || childTrace == "" || childResultLink != childTrace {
		t.Errorf("delivery spans %d, child trace %q, delegation result link %q", seen[key{"node.deliver", ""}], childTrace, childResultLink)
	}
}

func traceFields(rec slog.Record) map[string]slog.Value {
	f := make(map[string]slog.Value)
	rec.Attrs(func(a slog.Attr) bool { f[a.Key] = a.Value; return true })
	return f
}

func writeTraceNode(ctx context.Context, t *testing.T, conn *websocket.Conn, msg *v1.NodeMessage) {
	t.Helper()
	b, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(ctx, websocket.MessageBinary, b); err != nil {
		t.Fatal(err)
	}
}

func readTraceNode(ctx context.Context, t *testing.T, conn *websocket.Conn) *v1.GatewayMessage {
	t.Helper()
	_, b, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	msg := &v1.GatewayMessage{}
	if err := proto.Unmarshal(b, msg); err != nil {
		t.Fatal(err)
	}
	return msg
}

type traceListener struct {
	pending chan net.Conn
	closed  chan struct{}
	once    sync.Once
}

func (l *traceListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.pending:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *traceListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (*traceListener) Addr() net.Addr { return &net.TCPAddr{Port: 80} }

func (l *traceListener) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	local, remote := net.Pipe()
	var err error
	select {
	case l.pending <- remote:
		return local, nil
	case <-l.closed:
		err = net.ErrClosed
	case <-ctx.Done():
		err = ctx.Err()
	}
	_ = local.Close()
	_ = remote.Close()
	return nil, err
}
