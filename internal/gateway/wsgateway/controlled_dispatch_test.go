package wsgateway

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/node/nodetest"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestControlledWebSocket(t *testing.T) {
	for _, typ := range []websocket.MessageType{websocket.MessageBinary, websocket.MessageText} {
		for _, tc := range []struct{ name, code string }{
			{"allow", ""}, {"deny", "policy_denied"}, {"client", "check_unavailable"}, {"nil", "check_unavailable"}, {"error", "check_unavailable"}, {"unknown", "invalid_request"},
		} {
			t.Run(typ.String()+"/"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				memCores := memstore.New(memstore.Options{Now: (clock.Real{}).Now}).CoreStores()
				dir, inbox := memCores.Nodes, memCores.Inbox
				g := &Gateway{Hub: &node.Hub{Dir: dir, Inbox: inbox, Auth: node.InsecureDevAuth{}}}
				if tc.name != "nil" {
					g.CheckExecution = func(_ context.Context, nc *node.Conn, req *v1.ExecutionCheckRequest) (*v1.ExecutionCheckResponse, error) {
						if nc.BusinessLine != "biz" || nc.EndUser != "user" || nc.NodeID != "pc" || req.ExecutionProof != "proof" || tc.name == "client" || tc.name == "unknown" {
							t.Error("复核请求或身份错误")
						}
						if tc.name == "error" {
							return nil, errors.New("private")
						}
						resp := &v1.ExecutionCheckResponse{RequestId: req.RequestId, RejectionCode: tc.code, Authorized: tc.code == ""}
						if resp.Authorized {
							resp.ValidUntil = timestamppb.New(time.Now().Add(time.Second))
							resp.RevocationEpoch = 7
						}
						return resp, nil
					}
				}
				srv := httptest.NewTestServer(t, g)
				defer g.Shutdown()
				ws, _, err := websocket.Dial(ctx, "ws://example.com/v1/connect", &websocket.DialOptions{HTTPClient: srv.Client()})
				if err != nil {
					t.Fatal(err)
				}
				defer ws.CloseNow()
				exchange := func(m *v1.NodeMessage) *v1.GatewayMessage {
					t.Helper()
					marshal, unmarshal := proto.Marshal, proto.Unmarshal
					if typ == websocket.MessageText {
						marshal, unmarshal = pj.Marshal, protojson.Unmarshal
					}
					data, err := marshal(m)
					if err != nil {
						t.Fatal(err)
					}
					if m.GetExecutionCheck() != nil && tc.name == "unknown" && typ == websocket.MessageText {
						data = bytes.Replace(data, []byte(`"requestId"`), []byte(`"future":1,"requestId"`), 1)
					}
					if err := ws.Write(ctx, typ, data); err != nil {
						t.Fatal(err)
					}
					got, raw, err := ws.Read(ctx)
					if err != nil || got != typ {
						t.Fatalf("frame=%v err=%v", got, err)
					}
					out := &v1.GatewayMessage{}
					if err := unmarshal(raw, out); err != nil {
						t.Fatal(err)
					}
					return out
				}
				hello := &v1.Hello{NodeId: "pc", BusinessLine: "biz", EndUser: "user", ClientOnly: tc.name == "client"}
				if exchange(&v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: hello}}).GetWelcome() == nil {
					t.Fatal("握手失败")
				}
				req := &v1.ExecutionCheckRequest{RequestId: "r", SessionId: "s", EffectId: "e", DeliveryNo: 1, DispatchEpoch: 1, ExecutionProof: "proof"}
				if tc.name == "unknown" && typ == websocket.MessageBinary {
					req.ProtoReflect().SetUnknown([]byte{0x78, 1})
				}
				resp := exchange(&v1.NodeMessage{Msg: &v1.NodeMessage_ExecutionCheck{ExecutionCheck: req}}).GetExecutionChecked()
				if resp.GetRequestId() != "r" || resp.Authorized != (tc.code == "") || resp.RejectionCode != tc.code || (resp.Authorized && resp.RevocationEpoch != 7) {
					t.Fatalf("response=%v", resp)
				}
			})
		}
	}
}

func TestControlledDelivery(t *testing.T) {
	for _, modern := range []bool{true, false} {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		memCores := memstore.New(memstore.Options{Now: (clock.Real{}).Now}).CoreStores()
		dir, in := memCores.Nodes, memCores.Inbox
		h := &node.Hub{Dir: dir, Inbox: in, Auth: node.InsecureDevAuth{}, KeysetInfo: func() (string, uint64) { return "fp", 1 }}
		g := &Gateway{Hub: h}
		srv := httptest.NewTestServer(t, g)
		defer g.Shutdown()
		ws, _, err := websocket.Dial(ctx, "ws://example.com/v1/connect", &websocket.DialOptions{HTTPClient: srv.Client()})
		if err != nil {
			t.Fatal(err)
		}
		defer ws.CloseNow()
		read := func() *v1.GatewayMessage {
			t.Helper()
			_, b, err := ws.Read(ctx)
			if err != nil {
				t.Fatal(err)
			}
			m := &v1.GatewayMessage{}
			if err := proto.Unmarshal(b, m); err != nil {
				t.Fatal(err)
			}
			return m
		}
		hello := &v1.Hello{NodeId: "pc", BusinessLine: "bl", EndUser: "u"}
		if modern {
			hello.DispatchFeatures = &v1.DispatchFeatures{SupportedVersions: []uint32{1}, ApprovalProof: true, ExecutionProof: true, OnlineExecutionCheck: true}
		} else {
			if err := in.PutItem(ctx, "u", "pc", &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: nodetest.ControlledCall(1)}}); err != nil {
				t.Fatal(err)
			}
		}
		b, err := proto.Marshal(&v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: hello}})
		if err != nil {
			t.Fatal(err)
		}
		if err := ws.Write(ctx, websocket.MessageBinary, b); err != nil {
			t.Fatal(err)
		}
		w := read().GetWelcome()
		if w == nil || (w.DispatchSelection != nil) != modern {
			t.Fatal(w)
		}
		if modern {
			sel := w.DispatchSelection
			if sel.Version != 1 || !sel.ApprovalProof || !sel.ExecutionProof || !sel.OnlineExecutionCheck || sel.KeysetSha256 != "fp" {
				t.Fatal(sel)
			}
			for _, no := range []uint64{1, 2} {
				ci := nodetest.ControlledCall(no)
				if err := h.DispatchControlled(ctx, "u", "pc", ci); err != nil {
					t.Fatal(err)
				}
				if m := read(); !proto.Equal(m.GetInvoke(), ci) {
					t.Fatalf("delivery %d: %v", no, m)
				}
			}
			if err := h.Cancel(ctx, "u", "pc", "call"); err != nil {
				t.Fatal(err)
			}
			if id := read().GetCancel().GetCallId(); id != "call" {
				t.Fatal(id)
			}
		}
		// 同一快照中，未协商端只能看到后面的裸调用。已协商端不得重复 Cancel。
		if err := h.Dispatch(ctx, "u", "pc", &v1.DispatchInvoke{CallId: "marker"}); err != nil {
			t.Fatal(err)
		}
		if m := read(); m.GetInvoke().GetCallId() != "marker" {
			t.Fatal(m)
		}
	}
}

// 让收件箱消费方在结果处理函数返回前观察到删除，确定性复现 Cancel 抢在 ResultAck 前送达。
type receiptInbox struct {
	node.Inbox
	initial  uint64
	observed chan struct{}
}

func (in *receiptInbox) Remove(ctx context.Context, user, id, call string) error {
	if err := in.Inbox.Remove(ctx, user, id, call); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-in.observed:
		return nil
	}
}

func (in *receiptInbox) Wait(ctx context.Context, user, id string, version uint64) error {
	if version > in.initial {
		select {
		case in.observed <- struct{}{}:
		default:
		}
	}
	return in.Inbox.Wait(ctx, user, id, version)
}

func TestReceiptDoesNotCancelCompletedCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	memCores := memstore.New(memstore.Options{Now: (clock.Real{}).Now}).CoreStores()
	dir, inbox := memCores.Nodes, memCores.Inbox
	if err := inbox.Put(ctx, "u", "pc", &v1.DispatchInvoke{CallId: "done"}); err != nil {
		t.Fatal(err)
	}
	_, version, err := inbox.PendingItems(ctx, "u", "pc")
	if err != nil {
		t.Fatal(err)
	}
	in := &receiptInbox{Inbox: inbox, initial: version, observed: make(chan struct{}, 1)}
	g := &Gateway{Hub: &node.Hub{Dir: dir, Inbox: in, Auth: node.InsecureDevAuth{}}}
	srv := httptest.NewTestServer(t, g)
	defer g.Shutdown()
	ws := connectedNode(t, srv)
	read := func() *v1.GatewayMessage {
		t.Helper()
		_, raw, err := ws.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		msg := &v1.GatewayMessage{}
		if err := protojson.Unmarshal(raw, msg); err != nil {
			t.Fatal(err)
		}
		return msg
	}
	if id := read().GetInvoke().GetCallId(); id != "done" {
		t.Fatal("expected pending invocation")
	}
	if err := ws.Write(ctx, websocket.MessageText, []byte(`{"result":{"call_id":"done"}}`)); err != nil {
		t.Fatal(err)
	}
	if msg := read(); msg.GetResultAck().GetCallId() != "done" {
		t.Fatalf("want ResultAck, got %T", msg.GetMsg())
	}
}

func TestLateReceiptDoesNotHideWithdrawal(t *testing.T) {
	var d deliveries
	if !d.begin("a", 1, 1) || !d.begin("a", 1, 2) || d.begin("a", 1, 1) || d.begin("a", 1, 2) {
		t.Fatal("delivery order")
	}
	d.answer("a", 1, 1)
	if !d.begin("b", 1, 1) {
		t.Fatal("new delivery")
	}
	d.answer("b", 1, 1)
	if got := d.withdrawn(nil); len(got) != 1 || got[0] != "a" {
		t.Fatalf("withdrawn=%v", got)
	}
	if got := d.withdrawn(nil); len(got) != 0 || len(d.sent) != 0 {
		t.Fatal("retained completed delivery")
	}
}
