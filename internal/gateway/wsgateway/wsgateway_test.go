package wsgateway

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func dialGateway(ctx context.Context, srv *httptest.Server) (*websocket.Conn, *http.Response, error) {
	return websocket.Dial(ctx, "ws://example.com/v1/connect", &websocket.DialOptions{HTTPClient: srv.Client()})
}

func TestHelloRejectsInvalidCapabilityRisk(t *testing.T) {
	for _, typ := range []websocket.MessageType{websocket.MessageText, websocket.MessageBinary} {
		for _, risk := range []v1.Risk{v1.Risk_RISK_UNSPECIFIED, v1.Risk(99)} {
			t.Run(typ.String()+"/"+risk.String(), func(t *testing.T) {
				memCores := memstore.New(memstore.Options{Now: (clock.Real{}).Now}).CoreStores()
				dir, inbox := memCores.Nodes, memCores.Inbox
				g := &Gateway{Hub: &node.Hub{Dir: dir, Inbox: inbox, Auth: node.InsecureDevAuth{}}}
				srv := httptest.NewTestServer(t, g)
				defer g.Shutdown()
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				ws, _, err := dialGateway(ctx, srv)
				if err != nil {
					t.Fatal(err)
				}
				defer ws.CloseNow()
				hello := &v1.Hello{NodeId: "pc", BusinessLine: "bl", EndUser: "u",
					Capabilities: []*v1.CapabilitySpec{{Name: "send", Risk: risk}}}
				marshal := proto.Marshal
				if typ == websocket.MessageText {
					marshal = pj.Marshal
				}
				data, err := marshal(&v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: hello}})
				if err != nil {
					t.Fatal(err)
				}
				if err := ws.Write(ctx, typ, data); err != nil {
					t.Fatal(err)
				}
				if _, _, err := ws.Read(ctx); websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
					t.Errorf("expected policy violation, got %v", err)
				}
				if _, err := dir.Get(ctx, "u", "pc"); !errors.Is(err, node.ErrNotFound) {
					t.Fatalf("invalid hello registered: %v", err)
				}
			})
		}
	}
}

func TestInvokeDeliveryTrace(t *testing.T) {
	tracer, recorder := tracing.NewRecorder()
	gw := &Gateway{Hub: &node.Hub{Tracer: tracer}}
	inv := &v1.DispatchInvoke{SessionId: "session", ExecId: "exec", CallId: "call", ParamsJson: []byte(`{"private":true}`)}
	for _, sendErr := range []error{nil, context.Canceled} {
		err := gw.sendInvoke(t.Context(), func(_ context.Context, msg *v1.GatewayMessage) error {
			if msg.GetInvoke() != inv {
				t.Fatal("gateway changed the invocation")
			}
			return sendErr
		}, inv)
		if !errors.Is(err, sendErr) {
			t.Fatalf("sendInvoke returned %v, want %v", err, sendErr)
		}
	}
	records := recorder.Records()
	if len(records) != 2 {
		t.Fatalf("expected two deliveries, got %v", records)
	}
	for i, rec := range records {
		f := make(map[string]slog.Value)
		rec.Attrs(func(a slog.Attr) bool { f[a.Key] = a.Value; return true })
		if f[tracing.FieldName].String() != "node.deliver" || f[tracing.FieldTraceID].String() != tracing.TraceID("exec") ||
			f[tracing.FieldSession].String() != "session" || f[tracing.FieldExec].String() != "exec" ||
			f[tracing.FieldEffectID].String() != "call" || f[tracing.FieldOutcome].String() != []string{"ok", "canceled"}[i] ||
			f[tracing.FieldExecEpoch].Kind() != slog.KindAny {
			t.Errorf("delivery span = %v", f)
		}
	}
}

// TestHandshakesAreLimited：同时进行的握手达到上限时，新的接入在排队 HandshakeWait 后以 503 拒绝，并给出
// Retry-After；握手名额在连接完成握手或放弃后归还。
func TestHandshakesAreLimited(t *testing.T) {
	g := &Gateway{Hub: &node.Hub{}, MaxHandshakes: 1, HandshakeWait: 50 * time.Millisecond}
	srv := httptest.NewTestServer(t, g)
	ctx := context.Background()

	// 第一条连接不发 Hello，一直占着唯一的握手名额。
	slow, _, err := dialGateway(ctx, srv)
	if err != nil {
		t.Fatal(err)
	}
	_, resp, err := dialGateway(ctx, srv)
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("second handshake: resp %v, err %v; want 503", resp, err)
	}
	if n, err := strconv.Atoi(resp.Header.Get("Retry-After")); err != nil || n < 2 || n > 10 {
		t.Fatalf("Retry-After = %q", resp.Header.Get("Retry-After"))
	}
	// 第一条连接放弃握手后名额归还：新的接入不再被拒绝（因为不发 Hello，之后由网关关闭）。
	slow.CloseNow()
	deadline := time.Now().Add(2 * time.Second)
	for {
		c, resp, err := dialGateway(ctx, srv)
		if err == nil {
			c.CloseNow()
			break
		}
		if resp == nil || resp.StatusCode != http.StatusServiceUnavailable || time.Now().After(deadline) {
			t.Fatalf("handshake slot not released: resp %v, err %v", resp, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestGatewayNilAndUnconfiguredHubFailsClosed 验证 Gateway 为 nil 或未配置 Hub 时，
// Shutdown、普通 HTTP 请求与 WebSocket 握手均安全失败（返回 501 unimplemented）而不 panic。
func TestGatewayNilAndUnconfiguredHubFailsClosed(t *testing.T) {
	var nilGW *Gateway
	nilGW.Shutdown()
	for _, tc := range []struct {
		name string
		gw   *Gateway
	}{
		{name: "nil_gateway", gw: nil},
		{name: "nil_hub", gw: &Gateway{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.gw.Shutdown()
			srv := httptest.NewServer(tc.gw)
			defer srv.Close()

			for _, path := range []string{"/v1/connect", "/v1/nodes/connect"} {
				// 1. 普通 HTTP 请求
				resp, err := srv.Client().Get(srv.URL + path)
				if err != nil {
					t.Fatalf("GET %s: %v", path, err)
				}
				var body struct {
					Code  string `json:"code"`
					Error string `json:"error"`
				}
				if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
					t.Fatalf("decode %s: %v", path, err)
				}
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusNotImplemented || body.Code != "unimplemented" {
					t.Fatalf("GET %s = %d %+v, want 501 unimplemented", path, resp.StatusCode, body)
				}

				// 2. WebSocket Dial 请求
				wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + path
				ws, wsResp, wsErr := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{HTTPClient: srv.Client()})
				if ws != nil {
					_ = ws.CloseNow()
					t.Fatalf("Dial %s succeeded unexpectedly", path)
				}
				if wsErr == nil || wsResp == nil || wsResp.StatusCode != http.StatusNotImplemented {
					t.Fatalf("Dial %s = resp %v err %v, want 501", path, wsResp, wsErr)
				}
				var wsBody struct {
					Code string `json:"code"`
				}
				if err := json.NewDecoder(wsResp.Body).Decode(&wsBody); err != nil {
					t.Fatalf("decode ws %s: %v", path, err)
				}
				_ = wsResp.Body.Close()
				if wsBody.Code != "unimplemented" {
					t.Fatalf("Dial %s code = %q, want unimplemented", path, wsBody.Code)
				}
			}
		})
	}
}
