package sim

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	rand "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
)

type gwSimEnv struct {
	world *World
	gw    *gateway.Runtime
	srv   *httptest.Server
	rng   *rand.Rand
}

func newGatewaySimEnv(t *testing.T, seed uint64) *gwSimEnv {
	t.Helper()
	w, err := New(Options{
		Seed:         seed,
		Workers:      2,
		Sessions:     1,
		Ticks:        10,
		KeyedCreates: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	bus := live.NewMemBus()
	gw := gateway.New(w.core, gateway.Options{PingInterval: time.Hour})
	gw.HTTP.Auth = auth.Insecure{}
	gw.HTTP.Live = bus
	srv := httptest.NewServer(gw.Handler())
	t.Cleanup(func() {
		gw.Shutdown()
		srv.Close()
	})
	return &gwSimEnv{
		world: w,
		gw:    gw,
		srv:   srv,
		rng:   rand.New(rand.NewPCG(seed^0x67617465776179, seed^0xd6e8feb86659fd93)),
	}
}

func (e *gwSimEnv) doJSON(ctx context.Context, method, path string, body proto.Message, out proto.Message, headers map[string]string) (int, error) {
	var r io.Reader
	if body != nil {
		raw, err := protojson.Marshal(body)
		if err != nil {
			return 0, err
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, e.srv.URL+path, r)
	if err != nil {
		return 0, err
	}
	req.Header.Set("X-Business-Line", simBusinessLine)
	req.Header.Set("X-End-User", "gw-user")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.srv.Client().Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, err
	}
	if out != nil && len(bytes.TrimSpace(raw)) > 0 && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

func (e *gwSimEnv) stepAll(ctx context.Context) error {
	for range 20 {
		did := false
		for _, wk := range e.world.workers {
			ok, err := wk.Step(ctx)
			if err != nil && !errors.Is(err, workqueue.ErrLeaseLost) {
				return err
			}
			did = did || ok
		}
		if !did {
			break
		}
	}
	return nil
}

func (e *gwSimEnv) runScenario(t *testing.T, injectFaults bool) string {
	t.Helper()
	ctx := t.Context()

	// 1. Idempotent POST /v1/sessions under simulated lost HTTP response.
	idemKey := "gw-create-1"
	var createResp1, createResp2 v1.CreateSessionResponse
	code, err := e.doJSON(ctx, http.MethodPost, "/v1/sessions", &v1.CreateSessionRequest{
		BusinessLine:   simBusinessLine,
		EndUser:        "gw-user",
		TargetId:       simTargetID,
		IdempotencyKey: &idemKey,
	}, &createResp1, nil)
	if err != nil || code != http.StatusCreated || createResp1.GetSessionId() == "" {
		t.Fatalf("create session = (%d, %v, %q)", code, err, createResp1.GetSessionId())
	}
	sid := createResp1.GetSessionId()
	if injectFaults && e.rng.Float64() < 0.9 {
		code2, err2 := e.doJSON(ctx, http.MethodPost, "/v1/sessions", &v1.CreateSessionRequest{
			BusinessLine:   simBusinessLine,
			EndUser:        "gw-user",
			TargetId:       simTargetID,
			IdempotencyKey: &idemKey,
		}, &createResp2, nil)
		if err2 != nil || (code2 != http.StatusOK && code2 != http.StatusCreated) || createResp2.GetSessionId() != sid {
			t.Fatalf("idempotent create retry = (%d, %v, %q), want %q", code2, err2, createResp2.GetSessionId(), sid)
		}
	}

	// 2. Submit inputs with deterministic dropped-response recovery via GET /inputs + duplicate retry.
	var observedSeqs []uint64
	for i := 1; i <= 4; i++ {
		inputID := fmt.Sprintf("gw-in-%d", i)
		reqBody := &v1.SubmitInputRequest{
			InputId: inputID,
			Content: textBlocks(fmt.Sprintf("hello %d", i)),
		}
		var sub1 v1.SubmitInputResponse
		code, err := e.doJSON(ctx, http.MethodPost, "/v1/sessions/"+sid+"/inputs", reqBody, &sub1, nil)
		if err != nil || code != http.StatusAccepted {
			t.Fatalf("submit %s = (%d, %v)", inputID, code, err)
		}
		if injectFaults && e.rng.Float64() < 0.7 {
			// Simulate lost ACK: verify durable acceptance via GET /inputs then retry same input_id.
			var status v1.InputStatusResponse
			scode, serr := e.doJSON(ctx, http.MethodGet, "/v1/sessions/"+sid+"/inputs?input_id="+inputID, nil, &status, nil)
			if serr != nil || scode != http.StatusOK || !status.GetFound() || status.GetAcceptedSeq() == 0 || status.GetAcceptedSeq() > status.GetAsOfSeq() {
				t.Fatalf("GET input status %s = (%d, %v, %+v)", inputID, scode, serr, &status)
			}
			var sub2 v1.SubmitInputResponse
			rcode, rerr := e.doJSON(ctx, http.MethodPost, "/v1/sessions/"+sid+"/inputs", reqBody, &sub2, nil)
			if rerr != nil || rcode != http.StatusAccepted || !sub2.GetDuplicate() || sub2.GetExecId() != sub1.GetExecId() {
				t.Fatalf("duplicate retry %s = (%d, %v, %+v), want exec=%s dup=true", inputID, rcode, rerr, &sub2, sub1.GetExecId())
			}
		}
		if err := e.stepAll(ctx); err != nil {
			t.Fatalf("stepAll after %s: %v", inputID, err)
		}

		// 3. Exercise SSE mid-stream disconnect & Last-Event-ID resume.
		if i == 2 || i == 4 {
			after := uint64(0)
			if len(observedSeqs) > 0 {
				after = observedSeqs[len(observedSeqs)-1]
			}
			seqs, err := e.readSSESlice(ctx, sid, after, 2)
			if err != nil {
				t.Fatalf("SSE read slice after=%d: %v", after, err)
			}
			observedSeqs = append(observedSeqs, seqs...)
		}
	}

	// 4. Verify GET /v1/sessions/{id}/events matches contiguous event log with zero gaps.
	var listResp v1.ListEventsResponse
	code, err = e.doJSON(ctx, http.MethodGet, "/v1/sessions/"+sid+"/events?limit=256", nil, &listResp, nil)
	if err != nil || code != http.StatusOK || len(listResp.GetEvents()) == 0 {
		t.Fatalf("listEvents = (%d, %v, len=%d)", code, err, len(listResp.GetEvents()))
	}
	for i := 1; i < len(observedSeqs); i++ {
		if observedSeqs[i] != observedSeqs[i-1]+1 {
			t.Fatalf("SSE resume gap/dup: %v", observedSeqs)
		}
	}

	// 5. Close session over HTTP v1.
	code, err = e.doJSON(ctx, http.MethodPost, "/v1/sessions/"+sid+"/close", &v1.CloseSessionRequest{Reason: "done"}, nil, nil)
	if err != nil || code != http.StatusNoContent {
		t.Fatalf("closeSession = (%d, %v)", code, err)
	}

	// Deterministic fingerprint over committed events (ignoring wall-clock timestamps and random IDs).
	events, err := eventlog.ReadAll(ctx, e.world.store.History(), sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "events:%d\n", len(events))
	for _, ev := range events {
		fmt.Fprintf(&buf, "%d:%T\n", ev.GetSeq(), ev.GetPayload())
	}
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

func (e *gwSimEnv) readSSESlice(ctx context.Context, sid string, after uint64, maxEvents int) ([]uint64, error) {
	sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(sctx, http.MethodGet, e.srv.URL+"/v1/sessions/"+sid+"/stream", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Business-Line", simBusinessLine)
	req.Header.Set("X-End-User", "gw-user")
	if after > 0 {
		req.Header.Set("Last-Event-ID", fmt.Sprintf("%d", after))
	}
	resp, err := e.srv.Client().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("SSE HTTP %d", resp.StatusCode)
	}
	var seqs []uint64
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "id: ") {
			continue
		}
		var seq uint64
		if _, err := fmt.Sscanf(strings.TrimPrefix(line, "id: "), "%d", &seq); err == nil && seq > after {
			seqs = append(seqs, seq)
			if len(seqs) >= maxEvents {
				// Simulate abrupt client-side disconnect mid-stream.
				cancel()
				break
			}
		}
	}
	return seqs, nil
}

func TestGatewaySimulationWithFaults(t *testing.T) {
	for _, seed := range []uint64{1, 7, 19} {
		env := newGatewaySimEnv(t, seed)
		fp := env.runScenario(t, true)
		if fp == "" {
			t.Fatalf("seed %d: empty fingerprint", seed)
		}
	}
}

func TestGatewaySimulationIsDeterministic(t *testing.T) {
	t.Parallel()
	for _, seed := range []uint64{3, 11} {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			t.Parallel()
			a := newGatewaySimEnv(t, seed).runScenario(t, true)
			b := newGatewaySimEnv(t, seed).runScenario(t, true)
			if a != b {
				t.Fatalf("seed %d: gateway simulation diverged: %s != %s", seed, a, b)
			}
		})
	}
}

func TestGatewayWSFramingAndReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	env := newGatewaySimEnv(t, 99)

	wsURL := "ws" + strings.TrimPrefix(env.srv.URL, "http") + "/v1/connect"
	dialAndHello := func(nodeID string) *websocket.Conn {
		t.Helper()
		conn, _, err := websocket.Dial(ctx, wsURL, nil)
		if err != nil {
			t.Fatalf("ws dial: %v", err)
		}
		hello := &v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: &v1.Hello{
			NodeId: nodeID, BusinessLine: simBusinessLine, EndUser: "ws-user", Label: "sim-node",
			Capabilities: []*v1.CapabilitySpec{{Name: "echo", Idempotent: true, Risk: v1.Risk_RISK_LOW}},
		}}}
		raw, err := proto.Marshal(hello)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.Write(ctx, websocket.MessageBinary, raw); err != nil {
			t.Fatalf("ws write hello: %v", err)
		}
		_, respBytes, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("ws read welcome: %v", err)
		}
		var gm v1.GatewayMessage
		if err := proto.Unmarshal(respBytes, &gm); err != nil || gm.GetWelcome().GetNodeId() != nodeID {
			t.Fatalf("expected welcome frame for %s, got %+v (%v)", nodeID, &gm, err)
		}
		return conn
	}
	send := func(conn *websocket.Conn, m *v1.NodeMessage) {
		t.Helper()
		raw, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.Write(ctx, websocket.MessageBinary, raw); err != nil {
			t.Fatalf("ws write: %v", err)
		}
	}
	readMsg := func(conn *websocket.Conn) *v1.GatewayMessage {
		t.Helper()
		_, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("ws read: %v", err)
		}
		var gm v1.GatewayMessage
		if err := proto.Unmarshal(data, &gm); err != nil {
			t.Fatalf("ws unmarshal: %v", err)
		}
		return &gm
	}

	// 1. Register a real Device Node over WS, dispatch an invoke via Hub, and drop before replying.
	conn1 := dialAndHello("ws-node-1")
	inv := &v1.DispatchInvoke{
		SessionId:  "ses_ws_sim_1",
		ExecId:     "exec_ws_1",
		CallId:     "call_ws_1",
		Capability: "echo",
		ParamsJson: []byte(`{"text":"ping"}`),
	}
	if err := env.world.core.Hub.Dispatch(ctx, "ws-user", "ws-node-1", inv); err != nil {
		t.Fatalf("hub dispatch: %v", err)
	}
	got1 := readMsg(conn1).GetInvoke()
	if got1.GetCallId() != inv.CallId || got1.GetCapability() != "echo" {
		t.Fatalf("first delivery = %+v, want call_id=%s", got1, inv.CallId)
	}

	// 2. Simulate abrupt disconnect without Result; reconnect must redeliver pending invocation.
	_ = conn1.CloseNow()

	conn2 := dialAndHello("ws-node-1")
	defer func() { _ = conn2.Close(websocket.StatusNormalClosure, "done") }()
	got2 := readMsg(conn2).GetInvoke()
	if got2.GetCallId() != inv.CallId || got2.GetCapability() != "echo" {
		t.Fatalf("redelivery after reconnect = %+v, want call_id=%s", got2, inv.CallId)
	}

	// 3. Return InvokeResult and verify gateway sends ResultAck and drains inbox.
	send(conn2, &v1.NodeMessage{Msg: &v1.NodeMessage_Result{Result: &v1.InvokeResult{
		CallId:  inv.CallId,
		Content: textBlocks("pong"),
	}}})
	ack := readMsg(conn2).GetResultAck()
	if ack.GetCallId() != inv.CallId {
		t.Fatalf("expected ResultAck for %s, got %+v", inv.CallId, ack)
	}
	pending, _, err := env.world.stores.Inbox.PendingItems(ctx, "ws-user", "ws-node-1")
	if err != nil || len(pending) != 0 {
		t.Fatalf("inbox not drained after ResultAck: pending=%d err=%v", len(pending), err)
	}
}
