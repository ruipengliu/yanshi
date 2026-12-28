package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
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
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/gateway/wsgateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/model/echo"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// 标记只出现在业务正文、用户身份和外部错误中。即使检测失败也不输出原始采样。
const privateMarker = "sensitive-e2e-fixture"

// 同一条追踪同时写入进程内记录、结构化日志与真实 OTLP 请求。
// 先等待角色退出与批次排空，再核对每条 Span，防止用空采样证明隐私。
func captureTelemetry(t *testing.T, wantLog string) (*tracing.Tracer, *tracing.Recorder, *slog.Logger) {
	t.Helper()
	var logs bytes.Buffer
	sink := slog.NewJSONHandler(&logs, nil)
	recorder := &tracing.Recorder{Handler: slog.DiscardHandler}
	delivered := make(map[string]string)
	var mu sync.Mutex
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			ResourceSpans []struct {
				ScopeSpans []struct {
					Spans []struct{ SpanID, Name string }
				}
			}
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
		if err != nil || r.Method != http.MethodPost || r.URL.Path != "/v1/traces" || r.Header.Get("Content-Type") != "application/json" ||
			json.Unmarshal(body, &payload) != nil || bytes.Contains(body, []byte(privateMarker)) {
			t.Error("unsafe or invalid OTLP request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, resource := range payload.ResourceSpans {
			for _, scope := range resource.ScopeSpans {
				for _, span := range scope.Spans {
					if span.SpanID == "" || span.Name == "" || delivered[span.SpanID] != "" {
						t.Error("missing or duplicate OTLP identity")
					}
					delivered[span.SpanID] = span.Name
				}
			}
		}
	}))
	t.Cleanup(collector.Close)
	exp, err := tracing.NewExporter(tracing.ExporterConfig{Endpoint: collector.URL, BatchSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		if err := exp.Shutdown(ctx); err != nil || exp.Dropped() != 0 || exp.ExportErrors() != 0 {
			t.Errorf("incomplete export: drops=%d errors=%d", exp.Dropped(), exp.ExportErrors())
			return
		}
		if logs.Len() == 0 || !bytes.Contains(logs.Bytes(), []byte(wantLog)) {
			t.Error("missing expected structured log")
		}
		records := recorder.Records()
		checkTelemetryPrivacy(t, records, logs.Bytes())
		mu.Lock()
		defer mu.Unlock()
		if len(records) != len(delivered) {
			t.Errorf("recorded %d spans, exported %d", len(records), len(delivered))
		}
		for _, record := range records {
			var spanID, name string
			record.Attrs(func(a slog.Attr) bool {
				switch a.Key {
				case tracing.FieldSpanID:
					spanID = a.Value.String()
				case tracing.FieldName:
					name = a.Value.String()
				}
				return true
			})
			if name == "" || delivered[spanID] != name {
				t.Error("exported span differs from the recorded span")
			}
		}
	})
	tracer := tracing.NewWithExporter(slog.New(slog.NewMultiHandler(recorder, sink)), exp)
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
			BusinessLine:  "bl",
			ID:            "parent",
			Version:       "1",
			Decider:       ep,
			AllowedModels: []string{"echo/any"},
			Capabilities:  []string{"device:*", "sandbox:*", "agent:helper", "local_note", "mcp:fixture/*"},
		},
		&target.Target{
			BusinessLine:  "bl",
			ID:            "helper",
			Version:       "1",
			Decider:       ep,
			AllowedModels: []string{"echo/any"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	tracer, recorder, logger := captureTelemetry(t, "node connected")
	stores := wiring.Memory(clk)
	models := model.NewGateway()
	models.Register("echo", echo.Provider{})
	localCap := capability.Func{
		S: capability.Spec{Name: "local_note", ReadOnly: true, Risk: v2.Risk_RISK_LOW},
		Fn: func(context.Context, capability.Invocation) ([]*v2.ContentBlock, error) {
			return model.TextBlocks("local ok " + privateMarker), nil
		},
	}

	var gwCore *wiring.Kernel
	var modelEndpoint *modelapi.Endpoint
	dec := &traceDecider{
		kernel: func() *wiring.Kernel { return gwCore },
		models: func() *modelapi.Endpoint { return modelEndpoint },
	}
	hc := &http.Client{Transport: dec}
	opts := wiring.Options{
		Clock:      clk,
		Targets:    targets,
		HTTPClient: hc,
		Blobs:      artifact.NewMemBlobs(),
		MCP:        traceMCPSource{},
		Local:      []capability.Capability{localCap},
		Security: wiring.SecurityOptions{
			NodeAuth:    node.InsecureDevAuth{},
			KernelKeys:  keys,
			AcceptRelay: func(_ context.Context, bl, _ string) (bool, error) { return bl == "bl", nil },
		},
		Models:        wiring.ModelOptions{Model: models},
		Limits:        wiring.LimitOptions{SandboxTools: true, DefaultTimeout: time.Minute},
		Observability: wiring.ObservabilityOptions{Tracer: tracer, Logger: logger},
	}
	gwCore = wiring.New(stores, opts)
	modelEndpoint = gateway.New(gwCore, gateway.Options{}).Models
	worker := runtime.New(wiring.New(stores, opts).WorkerConfig("worker-only", workqueue.Pool{}, nil))
	controller := wiring.New(stores, opts).ControllerConfig("sandbox-only", sandbox.NewFake(), nil)
	controller.IdleWait = 5 * time.Millisecond

	var roles sync.WaitGroup
	roles.Go(func() { worker.Run(ctx) })
	roles.Go(func() { controller.Run(ctx) })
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
		conn, _, err := websocket.Dial(ctx, "ws://gateway/v2/connect", &websocket.DialOptions{
			HTTPClient: &http.Client{Transport: transport},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.CloseNow() })
		writeTraceNode(ctx, t, conn, &v2.NodeMessage{Msg: &v2.NodeMessage_Hello{Hello: &v2.Hello{
			NodeId: "device", Label: "phone", BusinessLine: "bl", EndUser: privateMarker,
			Capabilities: []*v2.CapabilitySpec{{Name: "probe", Idempotent: true, Risk: v2.Risk_RISK_LOW}},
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
	res, err := gwCore.Service.Submit(ctx, sid, model.TextBlocks("trace-all "+privateMarker))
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
	writeTraceNode(ctx, t, device, &v2.NodeMessage{Msg: &v2.NodeMessage_Result{Result: &v2.InvokeResult{
		CallId: replay.GetCallId(), Content: model.TextBlocks("device result " + privateMarker),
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
	models func() *modelapi.Endpoint
}

func (d *traceDecider) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	mux := v2DecideMux(d.decide)
	mux.ServeHTTP(w, r)
	return w.Result(), nil
}

func (d *traceDecider) decide(ctx context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
	prop := &v2.Proposal{
		ProposalId:       fmt.Sprintf("trace-%s-%d", req.GetExecId(), req.GetStateRev()),
		ExecId:           req.GetExecId(),
		ExecEpoch:        req.GetExecEpoch(),
		ExpectedStateRev: req.GetStateRev(),
		ConsumedSeq:      req.GetFactsThrough(),
		Barrier:          v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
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
	// 通过 /v2/model/chat/completions 触发 loop.model span。
	mr := httptest.NewRequest("POST", modelapi.ModelBasePath+"/chat/completions",
		strings.NewReader(`{"model":"echo/any","messages":[{"role":"user","content":"`+privateMarker+`"}]}`))
	mr.Header.Set("Authorization", "Bearer "+req.GetStepToken())
	mw := httptest.NewRecorder()
	d.models().ServeExecutionChat(mw, mr)
	if mw.Code != http.StatusOK {
		return nil, fmt.Errorf("model endpoint failed: %d %s", mw.Code, mw.Body.String())
	}

	tgt, err := k.Options().Targets.Resolve(st.Created.GetBusinessLine(), st.Target.GetTargetId(), st.Target.GetVersion())
	if err != nil {
		return nil, err
	}
	tools, err := runtime.DispatchableExecutionTools(ctx, k.Catalog, st, tgt, k.Service.CurrentCapabilityScope)
	if err != nil {
		return nil, err
	}
	capIntent := func(intentID, name, rawArgs string) *v2.EffectIntent {
		var ver, recipient string
		for _, tool := range tools {
			if tool.Spec.Name == name || strings.EqualFold(tool.Spec.Name, name) {
				name = tool.Spec.Name
				ver = runtime.ToolVersion(tool).GetCapabilityVersion()
				recipient = tool.NodeID
				if recipient == "" {
					recipient = name
				}
				break
			}
		}
		args := json.RawMessage(rawArgs)
		digest, _ := jcs.ParamsSHA256(args)
		return &v2.EffectIntent{
			IntentId: intentID, Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY,
			CapabilityId: name, CapabilityVersion: ver,
			Recipient: recipient, Resource: "cap://" + name, ParamsJson: args,
			SafetyProjection: &v2.SafetyProjection{Recipient: recipient, PayloadSha256: digest},
		}
	}
	childArgs := json.RawMessage(`{"task":"echo"}`)
	childDigest, _ := jcs.ParamsSHA256(childArgs)
	intArgs := json.RawMessage(`{"question":"` + privateMarker + `"}`)
	intDigest, _ := jcs.ParamsSHA256(intArgs)
	endUser := st.Created.GetEndUser()
	prop.Control = &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}
	prop.Intents = []*v2.EffectIntent{
		capIntent("n1", "phone__probe", `{}`),
		capIntent("s1", "sandbox__run_python", `{"code":"print(42)"}`),
		{
			IntentId: "d1", Kind: v2.EffectKind_EFFECT_KIND_CHILD_EXECUTION,
			CapabilityId: "child_execution", CapabilityVersion: "v1",
			Recipient: "helper", Resource: "helper", ParamsJson: childArgs,
			SafetyProjection: &v2.SafetyProjection{Recipient: "helper", PayloadSha256: childDigest},
		},
		capIntent("l1", "local_note", `{}`),
		capIntent("m1", "mcp_fixture__note", `{}`),
		{
			IntentId: "i1", Kind: v2.EffectKind_EFFECT_KIND_INTERACTION,
			CapabilityId: "interaction", CapabilityVersion: "v1",
			Recipient: endUser, Resource: "interaction://user", ParamsJson: intArgs,
			SafetyProjection: &v2.SafetyProjection{Recipient: endUser, PayloadSha256: intDigest, Texts: []string{privateMarker}},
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
		{"loop.model", ""}:            true,
		{"proposal.commit", ""}:       true,
		{"effect.dispatch", ""}:       true,
		{"node.deliver", ""}:          true,
		{"tool.result", "node"}:       true,
		{"sandbox.exec", "sandbox"}:   true,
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

type traceMCPSource struct{}

func (traceMCPSource) Tools(context.Context, string, []string) ([]capability.Tool, error) {
	cp := capability.Func{
		S: capability.Spec{Name: "mcp_fixture__note", ReadOnly: true, Risk: v2.Risk_RISK_LOW},
		Fn: func(context.Context, capability.Invocation) ([]*v2.ContentBlock, error) {
			return model.TextBlocks("MCP result " + privateMarker), nil
		},
	}
	return []capability.Tool{{Spec: cp.Spec(), Local: cp}}, nil
}

func traceFields(rec slog.Record) map[string]slog.Value {
	f := make(map[string]slog.Value)
	rec.Attrs(func(a slog.Attr) bool { f[a.Key] = a.Value; return true })
	return f
}

func writeTraceNode(ctx context.Context, t *testing.T, conn *websocket.Conn, msg *v2.NodeMessage) {
	t.Helper()
	b, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(ctx, websocket.MessageBinary, b); err != nil {
		t.Fatal(err)
	}
}

func readTraceNode(ctx context.Context, t *testing.T, conn *websocket.Conn) *v2.GatewayMessage {
	t.Helper()
	_, b, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	msg := &v2.GatewayMessage{}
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
