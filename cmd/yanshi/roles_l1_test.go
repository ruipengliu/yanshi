package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/bridge"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/app"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/extloop"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/model/echo"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/service"
	"yanshi/internal/session"
)

type l1TestTransport struct{ handler http.Handler }

func (t l1TestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	t.handler.ServeHTTP(w, r)
	return w.Result(), nil
}

func TestPureL1MultiStep(t *testing.T) {
	for _, key := range []string{
		"YANSHI_PG_DSN", "YANSHI_PG_LISTEN_DSN", "YANSHI_SHARDS", "YANSHI_SESSION_KEY_SECRET", "YANSHI_ADAPTER_TOKEN",
		"YANSHI_KERNEL_URL", "YANSHI_L1_TOKEN", "ARK_API_KEY", "TOKENHUB_API_KEY", "YANSHI_LOCAL_API_KEY", "VOLC_SPEECH_API_KEY",
		"YANSHI_S3_ACCESS_KEY", "YANSHI_S3_SECRET_KEY",
	} {
		t.Setenv(key, "")
	}

	// 将 L0 放在独立的处理器中。L1 的启动路径只得到自己的 HTTP Handler。
	clk := clock.NewFake(time.Unix(1700000000, 0))
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, IDs: ids.Sequential})
	sid, err := core.Store.IDs.Session("end-user")
	if err != nil {
		t.Fatal(err)
	}
	const execID = "exec"
	if err := core.Store.Commit(t.Context(), &session.State{SessionID: sid},
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "end-user"}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: execID, ExecEpoch: 1, BizVersion: builtinL1Workflow}}},
	); err != nil {
		t.Fatal(err)
	}
	kernel := (&httpapi.Server{Auth: auth.Insecure{}, Service: core.Service,
		ExecutionNegotiation: bridge.StandardProfile(bridge.TierL0Mediated).HTTPHandler()}).Handler()
	l0 := orchestrator.Client{URL: "http://kernel.test", HTTP: &http.Client{Transport: l1TestTransport{kernel}}}

	called := false
	missing := filepath.Join(t.TempDir(), "missing")
	err = serveWithL1([]string{"-roles", "l1", "-agents", "", "-storage", "postgres", "-pg-dsn", "",
		"-shards", missing, "-mcp", missing, "-session-key-secret-file", missing, "-kernel-step-keys", missing, "-blob", "unavailable"},
		func(_ context.Context, addr string, mux http.Handler) error {
			called = true
			if addr != "127.0.0.1:8082" {
				t.Fatalf("default L1 address = %q", addr)
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
			if w.Code != http.StatusOK {
				t.Fatalf("readyz = %d", w.Code)
			}
			client := bridge.Client{URL: "http://l1.test", NegotiatePath: "/v1/l1/negotiate", DecidePath: "/v1/l1/decide",
				HTTP: &http.Client{Transport: l1TestTransport{mux}}, Profile: bridge.StandardProfile(bridge.TierL0Mediated)}
			neg, err := client.Negotiate(t.Context())
			if err != nil || neg.GetProtocolMajor() != 2 || neg.GetGuaranteeTier() != bridge.TierL0Mediated {
				t.Fatalf("negotiate = %v, %v", neg, err)
			}
			want := []v1.WaitOrDoneKind{v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE, v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE}
			for i, kind := range want {
				req, err := l0.BuildDecideRequest(t.Context(), sid, execID)
				if err != nil {
					t.Fatal(err)
				}
				p, err := client.HandleDecide(t.Context(), req)
				if err != nil || p.GetControl().GetKind() != kind || p.GetExpectedStateRev() != uint64(i) {
					t.Fatalf("decide step %d: %v, %v", i, p, err)
				}
				receipt, err := l0.Submit(t.Context(), sid, p)
				if err != nil || receipt.GetStateRev() != uint64(i+1) {
					t.Fatalf("submit step %d: %v, %v", i, receipt, err)
				}
				retry, err := l0.Submit(t.Context(), sid, p)
				if err != nil || !proto.Equal(receipt, retry) {
					t.Fatalf("retry step %d: %v, %v", i, retry, err)
				}
			}
			w = httptest.NewRecorder()
			kernel.ServeHTTP(w, httptest.NewRequest("GET", "/v1/sessions/"+sid+"/executions/"+execID, nil))
			if w.Code != http.StatusOK || !bytes.Contains(w.Body.Bytes(), []byte(`"status":"done"`)) {
				t.Fatalf("execution status: %d %s", w.Code, w.Body.String())
			}
			return nil
		})
	if !called || err != nil {
		t.Fatalf("pure L1 start: called=%v, err=%v", called, err)
	}
}

func TestL1BindAndToken(t *testing.T) {
	t.Setenv("YANSHI_L1_TOKEN", "")
	if err := serveWithL1([]string{"-roles", "l1", "-l1-addr", ":8082"},
		func(context.Context, string, http.Handler) error {
			t.Fatal("non-loopback L1 started without a token")
			return nil
		}); err == nil || !strings.Contains(err.Error(), "YANSHI_L1_TOKEN") {
		t.Fatalf("bind validation = %v", err)
	}
	roles, err := parseRoles("all")
	if err != nil || !roles["l1"] || !roles["gateway"] || !roles["worker"] || !roles["adapter"] || !roles["sandbox"] || !roles["janitor"] {
		t.Fatalf("roles=all: %v, %v", roles, err)
	}
	if addr, err := l1ListenAddr(roles, "", ""); addr != "" || err != nil {
		t.Fatalf("all roles default must share existing listeners: %q, %v", addr, err)
	}
	t.Setenv("YANSHI_L1_TOKEN", "isolated-token")
	err = serveWithL1([]string{"-roles", "l1", "-agents", "", "-l1-addr", ":8082"},
		func(_ context.Context, _ string, mux http.Handler) error {
			for _, test := range []struct {
				token  string
				status int
			}{{"", http.StatusUnauthorized}, {"other", http.StatusUnauthorized}, {"isolated-token", http.StatusOK}} {
				req := httptest.NewRequest("POST", "/v1/l1/negotiate", strings.NewReader(`{"protocolMajor":2}`))
				if test.token != "" {
					req.Header.Set("Authorization", "Bearer "+test.token)
				}
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, req)
				if w.Code != test.status {
					t.Fatalf("negotiate auth: %d, want %d", w.Code, test.status)
				}
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
}

func TestL1StandardEcho(t *testing.T) {
	def := &agentdef.Def{Name: "echo", Version: "1", Model: "echo/any", Instructions: "回答"}
	agents, err := agentdef.NewRegistry(def)
	if err != nil {
		t.Fatal(err)
	}
	logger, err := serveLogger(io.Discard, "text")
	if err != nil {
		t.Fatal(err)
	}
	mux, err := l1Mux(agents, "", "", "", logger)
	if err != nil {
		t.Fatal(err)
	}
	transport := l1TestTransport{mux}
	client := orchestrator.Client{URL: "http://l1.test", HTTP: &http.Client{Transport: transport}}
	req := &v1.DecideRequest{SessionId: "session", ExecId: "exec", ExecEpoch: 1, BizVersion: "1", AllowedModels: []string{def.Model},
		OptionalMeta: map[string]string{"agent_name": def.Name, "agent_version": def.Version, "end_user": "user"}, FactsThrough: 1,
		NewFacts: []*v1.Event{{SessionId: "session", Seq: 1, Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
			RunId: "exec", Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hello"}}}},
		}}}},
	}
	p, err := client.HandleDecide(t.Context(), req)
	if err != nil || p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE || len(p.GetIntents()) != 1 ||
		!bytes.Contains(p.GetIntents()[0].GetParamsJson(), []byte("echo: hello")) {
		t.Fatalf("standard echo = %v, %v", p, err)
	}
}

func TestL1ExecutionModelGrant(t *testing.T) {
	clk := clock.Real{}
	keys, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.GenerateKey(auth.PurposeStepToken, "biz", "test-step"); err != nil {
		t.Fatal(err)
	}
	def := &agentdef.Def{Name: "echo", Version: "1", Model: "echo/any"}
	agents, err := agentdef.NewRegistry(def)
	if err != nil {
		t.Fatal(err)
	}
	gw := model.NewGateway()
	gw.Register("echo", echo.Provider{})
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, IDs: ids.Sequential, KernelKeys: keys, Agents: agents, Model: gw})
	sid, err := core.Store.IDs.Session("user")
	if err != nil {
		t.Fatal(err)
	}
	st := &session.State{SessionID: sid}
	start := func(epoch uint64) *v1.Event {
		return &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: epoch, BizVersion: "1"}}}
	}
	if err := core.Store.Commit(t.Context(), st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user", Agent: def.Ref()}}},
		start(1)); err != nil {
		t.Fatal(err)
	}
	req, err := core.Service.BuildDecideRequest(t.Context(), st, "exec")
	if err != nil {
		t.Fatal(err)
	}
	chat := func(modelRef string, code int) {
		t.Helper()
		r := httptest.NewRequest("POST", extloop.EndpointPath, strings.NewReader(`{"model":"`+modelRef+`","messages":[{"role":"user","content":"inside L0"}]}`))
		r.Header.Set("Authorization", "Bearer "+req.GetStepToken())
		w := httptest.NewRecorder()
		core.LoopModels.ServeHTTP(w, r)
		if w.Code != code || (code == http.StatusOK && !strings.Contains(w.Body.String(), "echo: inside L0")) {
			t.Fatalf("model gateway status %d, want %d: %s", w.Code, code, w.Body.String())
		}
	}
	chat("echo/any", http.StatusOK)
	chat("echo/some-other-model", http.StatusBadRequest)
	if err := core.Store.Commit(t.Context(), st, start(2)); err != nil {
		t.Fatal(err)
	}
	chat("echo/any", http.StatusUnauthorized)
}

type l1ToolModel struct{}

func (l1ToolModel) Generate(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
	if len(req.Tools) != 1 || req.Tools[0].Name != "clock_now" {
		return nil, service.ErrInvalid
	}
	return &model.Response{ToolCalls: []*v1.ToolCall{{Capability: "clock_now", ArgumentsJson: "{}"}}}, nil
}

func TestL1StandardCapabilityProposal(t *testing.T) {
	const capID, recipient, resource = "clock_now", "clock-adapter", "business-clock"
	clk := clock.NewFake(time.Unix(1700000000, 0))
	def := &agentdef.Def{Name: "clock-agent", Version: "1", Model: "test/clock", Capabilities: []string{capID}}
	agents, err := agentdef.NewRegistry(def)
	if err != nil {
		t.Fatal(err)
	}
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, IDs: ids.Sequential, Agents: agents,
		ExecutionTarget: func(_ context.Context, st *session.State, id string) (string, string, error) {
			if st.Created.GetBusinessLine() != "biz" || id != capID {
				return "", "", service.ErrInvalid
			}
			return recipient, resource, nil
		},
		ResolveEffect: func(_ context.Context, _ *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
			if intent.GetCapabilityId() != capID || intent.GetRecipient() != recipient || intent.GetResource() != resource {
				return service.EffectPolicy{}, service.ErrInvalid
			}
			return service.EffectPolicy{
				AdapterID: recipient, ReconcileUntil: clk.Now().Add(time.Hour),
				Capability: &v1.AdapterCapabilitySpec{CapabilityId: capID, CapabilityVersion: intent.GetCapabilityVersion(), CanonicalizerVersion: "jcs"},
			}, nil
		},
	})
	sid, err := core.Store.IDs.Session("user")
	if err != nil {
		t.Fatal(err)
	}
	const execID = "exec"
	st := &session.State{SessionID: sid}
	if err := core.Store.Commit(t.Context(), st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user", Agent: def.Ref()}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: execID, ExecEpoch: 1, BizVersion: def.Version}}}); err != nil {
		t.Fatal(err)
	}
	kernel := (&httpapi.Server{Service: core.Service, ExecutionOptions: core.ExecutionOptions,
		ExecutionNegotiation: bridge.StandardProfile(bridge.TierL0Mediated).HTTPHandler()}).Handler()
	l0 := orchestrator.Client{URL: "http://kernel.test", HTTP: &http.Client{Transport: l1TestTransport{kernel}}}
	l1 := orchestrator.Client{URL: "http://l1.test", HTTP: &http.Client{Transport: l1TestTransport{orchestrator.HTTPHandler(
		stdloop.Loop{Model: l1ToolModel{}, Resolve: func(_ context.Context, req *v1.DecideRequest) (decisionstep.Step, error) {
			return stdloop.FactStep(req, def.Instructions, def.Context), nil
		}}, nil)}}}
	req, err := l0.BuildDecideRequest(t.Context(), sid, execID)
	if err != nil {
		t.Fatal(err)
	}
	if meta := req.GetOptionalMeta(); meta["recipient."+capID] != recipient || meta["resource."+capID] != resource {
		t.Fatalf("capability target metadata = %v", meta)
	}
	p, err := l1.HandleDecide(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.GetIntents()) != 1 || p.GetIntents()[0].GetKind() != v1.EffectKind_EFFECT_KIND_CAPABILITY ||
		p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS {
		t.Fatalf("capability proposal = %v", p)
	}
	intent := p.GetIntents()[0]
	if intent.GetRecipient() != recipient || intent.GetResource() != resource ||
		intent.GetCapabilityVersion() != req.GetCapabilities()[0].GetCapabilityVersion() ||
		intent.GetSafetyProjection().GetPayloadSha256() == "" {
		t.Fatalf("unbound capability intent = %v", intent)
	}
	changed := proto.CloneOf(p)
	changed.Intents[0].Recipient = "another-recipient"
	changed.Intents[0].SafetyProjection.Recipient = "another-recipient"
	if _, err := l0.Submit(t.Context(), sid, changed); err == nil {
		t.Fatal("L0 accepted a capability target different from the configured route")
	}
	reply, err := l0.Submit(t.Context(), sid, p)
	if err != nil || reply.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
		t.Fatalf("submit = %v, %v", reply, err)
	}
	effectID := reply.GetEffectIdsByIntent()[intent.GetIntentId()]
	if effectID == "" {
		t.Fatal("accepted intent has no effect ID")
	}
	row, err := core.Stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effectID})
	if err != nil || row.Recipient != recipient || row.Resource != resource || row.ParamsSHA256 != intent.GetSafetyProjection().GetPayloadSha256() {
		t.Fatalf("effect binding = %+v, %v", row, err)
	}
	st, err = core.Service.Load(t.Context(), sid)
	if err != nil {
		t.Fatal(err)
	}
	e := st.Executions[execID]
	if e.Status != session.ExecutionWaiting || len(e.WaitEffectIDs) != 1 || e.WaitEffectIDs[0] != effectID {
		t.Fatalf("resume checkpoint = %+v", e)
	}
}
