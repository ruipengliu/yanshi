package gateway_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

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
		BusinessLine: "acme",
		ID:           "assistant",
		Version:      "1",
		Default:      true,
		Decider:      target.DeciderEndpoint{URL: "https://decider.example"},
	})
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:   clk,
		Targets: targets,
		Blobs:   artifact.NewMemBlobs(),
		Security: wiring.SecurityOptions{
			KernelKeys: keyring,
			NodeAuth:   node.InsecureDevAuth{},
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

	// 1. GET /v1/targets
	resp := authedReq(http.MethodGet, "/v1/targets?business_line=acme", nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/targets status = %d", resp.StatusCode)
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

	// 2. POST/GET /v1/snapshots with valid step token
	sid, err := k.Service.Create(ctx, service.CreateRequest{BusinessLine: "acme", EndUser: "u1", TargetID: "assistant"})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := k.Service.Submit(ctx, sid, []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "ping"}}}})
	if err != nil {
		t.Fatal(err)
	}
	st, err := k.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.ExecID, BizVersion: "1", ExecEpoch: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	token, err := keyring.SignStepToken("acme", auth.StepTokenBinding{
		Audience:     service.ExecutionStepAudience,
		ExecID:       sub.ExecID,
		ExecEpoch:    1,
		SessionID:    sid,
		BusinessLine: "acme",
		EndUser:      "u1",
	}, auth.KernelTokenLifetime{JTI: "j1", IssuedAt: clk.Now(), ExpiresAt: clk.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	putReq, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/snapshots", strings.NewReader("snapshot-bytes"))
	if err != nil {
		t.Fatal(err)
	}
	putReq.Header.Set("Authorization", "Bearer "+token)
	putResp, err := srv.Client().Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	defer putResp.Body.Close()
	if putResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/snapshots status = %d", putResp.StatusCode)
	}
	var putOut struct {
		URI string `json:"uri"`
	}
	if err := json.NewDecoder(putResp.Body).Decode(&putOut); err != nil {
		t.Fatal(err)
	}
	artID, ok := artifact.ParseURI(putOut.URI)
	if !ok {
		t.Fatalf("unexpected snapshot URI: %q", putOut.URI)
	}
	getReq, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/snapshots/"+artID, nil)
	if err != nil {
		t.Fatal(err)
	}
	getReq.Header.Set("Authorization", "Bearer "+token)
	getResp, err := srv.Client().Do(getReq)
	if err != nil {
		t.Fatal(err)
	}
	defer getResp.Body.Close()
	gotBytes, _ := io.ReadAll(getResp.Body)
	if getResp.StatusCode != http.StatusOK || string(gotBytes) != "snapshot-bytes" {
		t.Fatalf("GET /v1/snapshots status=%d body=%q", getResp.StatusCode, string(gotBytes))
	}

	// 3. WebSocket /v1/connect handshake
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/connect", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	hello, err := proto.Marshal(&v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: &v1.Hello{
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
	var gm v1.GatewayMessage
	if err := proto.Unmarshal(raw, &gm); err != nil || gm.GetWelcome().GetNodeId() != "dev1" {
		t.Fatalf("unexpected WS welcome: %v err=%v", &gm, err)
	}
}
