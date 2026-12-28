package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/model/echo"
)

type fakeSpeech struct{}

func (fakeSpeech) Recognize(context.Context, []byte) (string, time.Duration, error) {
	return "hello", time.Second, nil
}

func (fakeSpeech) Synthesize(context.Context, string) ([]byte, int, error) {
	return []byte("pcm"), 16000, nil
}

var _ modelgw.SpeechProvider = fakeSpeech{}

func TestAllowedRealtimeModelsByBusinessLineAndVersion(t *testing.T) {
	reg, err := target.NewRegistry(
		&target.Target{BusinessLine: "bl1", ID: "voice", Version: "v1", AllowedRealtimeModels: []string{"m1"}},
		&target.Target{BusinessLine: "bl2", ID: "voice", Version: "v1", Retired: true, AllowedRealtimeModels: []string{"m2"}},
		&target.Target{BusinessLine: "bl2", ID: "voice", Version: "v2", Default: true, AllowedRealtimeModels: []string{"m3"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(wiring.Memory(clock.Real{}), wiring.Options{Targets: reg})
	rt := gateway.New(k, gateway.Options{})
	defer rt.Shutdown()
	allowed := rt.Calls.AllowedRealtimeModels
	ref := &v2.TargetRef{TargetId: "voice", Version: "v1"}
	models := allowed("bl2", ref)
	if !slices.Equal(models, []string{"m2"}) {
		t.Fatalf("bl2/voice@v1 = %v", models)
	}
	models[0] = "changed"
	if got := allowed("bl2", ref); !slices.Equal(got, []string{"m2"}) {
		t.Fatalf("shared model list: %v", got)
	}
	if got := allowed("bl1", ref); !slices.Equal(got, []string{"m1"}) {
		t.Fatalf("bl1/voice@v1 = %v", got)
	}
	if allowed("", ref) != nil || allowed("missing", ref) != nil || allowed("bl2", nil) != nil {
		t.Fatal("unexpected models for missing business line or target")
	}
}

func TestGatewayAssemblyEndToEnd(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Now().UTC().Truncate(time.Second))
	keyring, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := keyring.GenerateKey(auth.PurposeStepToken, "acme", "k1"); err != nil {
		t.Fatal(err)
	}
	targets, err := target.NewRegistry(&target.Target{
		BusinessLine:  "acme",
		ID:            "assistant",
		Version:       "1",
		Default:       true,
		AllowedModels: []string{"echo/any"},
		Decider:       target.DeciderEndpoint{URL: "https://decider.example"},
	})
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:   clk,
		Targets: targets,
		Security: wiring.SecurityOptions{
			KernelKeys:     keyring,
			NodeAuth:       node.InsecureDevAuth{},
			IdentityDomain: func(string) (string, bool) { return "acme-corp", true },
		},
		Models: wiring.ModelOptions{
			Model:    echo.Provider{},
			Speech:   fakeSpeech{},
			TTSModel: "fake/tts",
		},
		Observability: wiring.ObservabilityOptions{Live: live.NewMemBus()},
	})
	rt := gateway.New(k, gateway.Options{})
	srv := httptest.NewServer(rt.Handler())
	defer srv.Close()
	defer rt.Shutdown()

	authedReq := func(method, path string, body any) *http.Response {
		t.Helper()
		var buf bytes.Buffer
		if body != nil {
			if err := json.NewEncoder(&buf).Encode(body); err != nil {
				t.Fatal(err)
			}
		}
		req, err := http.NewRequestWithContext(ctx, method, srv.URL+path, &buf)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Business-Line", "acme")
		req.Header.Set("X-End-User", "u1")
		req.Header.Set("Content-Type", "application/json")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 1. GET /v2/targets
	resp := authedReq(http.MethodGet, "/v2/targets?business_line=acme", nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v2/targets status = %d", resp.StatusCode)
	}
	var targetList struct {
		Targets []struct {
			ID string `json:"id"`
		} `json:"targets"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&targetList); err != nil {
		t.Fatal(err)
	}
	if len(targetList.Targets) != 1 || targetList.Targets[0].ID != "assistant" {
		t.Fatalf("unexpected targets: %+v", targetList.Targets)
	}

	// 2. POST/GET /v2/grants
	grantResp := authedReq(http.MethodPost, "/v2/grants", map[string]any{
		"business_line": "acme",
		"end_user":      "u1",
		"to_line":       "billing",
		"scopes":        []string{"read"},
	})
	defer grantResp.Body.Close()
	if grantResp.StatusCode != http.StatusCreated && grantResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v2/grants status = %d", grantResp.StatusCode)
	}
	listGrantsResp := authedReq(http.MethodGet, "/v2/grants?business_line=acme&end_user=u1", nil)
	defer listGrantsResp.Body.Close()
	if listGrantsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v2/grants status = %d", listGrantsResp.StatusCode)
	}

	// 3. POST /v2/model/chat/completions with valid step token
	sid, err := k.Service.Create(ctx, service.CreateRequest{BusinessLine: "acme", EndUser: "u1", TargetID: "assistant"})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := k.Service.Submit(ctx, sid, model.TextBlocks("ping"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := k.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Store.Commit(ctx, st, &v2.Event{
		Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	token, err := keyring.SignStepToken("acme", auth.StepTokenBinding{
		Audience:     service.ExecutionModelAudience,
		ExecID:       sub.ExecID,
		ExecEpoch:    1,
		SessionID:    sid,
		BusinessLine: "acme",
		EndUser:      "u1",
	}, auth.KernelTokenLifetime{JTI: "j1", IssuedAt: clk.Now(), ExpiresAt: clk.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	chatReq, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/model/chat/completions",
		strings.NewReader(`{"model":"echo/any","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	chatReq.Header.Set("Authorization", "Bearer "+token)
	chatReq.Header.Set("Content-Type", "application/json")
	chatResp, err := srv.Client().Do(chatReq)
	if err != nil {
		t.Fatal(err)
	}
	defer chatResp.Body.Close()
	if chatResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v2/model/chat/completions status = %d", chatResp.StatusCode)
	}

	// 4. WebSocket /v2/connect handshake
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/v2/connect", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	hello, err := proto.Marshal(&v2.NodeMessage{Msg: &v2.NodeMessage_Hello{Hello: &v2.Hello{
		NodeId: "dev1", BusinessLine: "acme", EndUser: "u1", ClientOnly: true,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := ws.Write(ctx, websocket.MessageBinary, hello); err != nil {
		t.Fatal(err)
	}
	_, raw, err := ws.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var gm v2.GatewayMessage
	if err := proto.Unmarshal(raw, &gm); err != nil || gm.GetWelcome().GetNodeId() != "dev1" {
		t.Fatalf("unexpected WS welcome: %v err=%v", &gm, err)
	}

	// 5. Speech.Speak against delivered output
	st, err = k.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Store.Commit(ctx, st,
		&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
			EffectId: "e1", AdapterId: "output", CapabilityVersion: "1",
		}}},
		&v2.Event{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
			ExecId: sub.ExecID, ProposalId: "p1", EffectId: "e1", ParamsJson: []byte(`{"text":"hello"}`), SpeechText: "hello",
		}}},
	); err != nil {
		t.Fatal(err)
	}
	st, err = k.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	audio, err := rt.Speech.Speak(ctx, st, sub.ExecID)
	if err != nil || !bytes.HasPrefix(audio, []byte("RIFF")) || !bytes.HasSuffix(audio, []byte("pcm")) {
		t.Fatalf("Speech.Speak = %q, err=%v", audio, err)
	}
}
