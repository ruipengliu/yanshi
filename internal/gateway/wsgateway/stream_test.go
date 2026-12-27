package wsgateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/channel"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestStreamHandshake(t *testing.T) {
	g := &Gateway{Hub: &node.Hub{Auth: node.InsecureDevAuth{}}, Channel: &channel.Handler{}}
	srv := httptest.NewTestServer(t, g)
	for _, enc := range []struct {
		name string
		kind websocket.MessageType
	}{
		{"binary", websocket.MessageBinary},
		{"protojson", websocket.MessageText},
	} {
		for _, tc := range []struct {
			name  string
			offer *v2.StreamFeatures
			want  *v2.StreamFeatures
		}{
			{name: "legacy"},
			{name: "zero-version", offer: &v2.StreamFeatures{ReceivedAck: true, RenderedSampleAck: true}},
			{name: "receive-only", offer: &v2.StreamFeatures{Version: 2, ReceivedAck: true}, want: &v2.StreamFeatures{Version: 1, ReceivedAck: true}},
			{name: "rendered-only", offer: &v2.StreamFeatures{Version: 1, RenderedSampleAck: true}, want: &v2.StreamFeatures{Version: 1, RenderedSampleAck: true}},
		} {
			t.Run(enc.name+"/"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				ws, _, err := dialGateway(ctx, srv)
				if err != nil {
					t.Fatal(err)
				}
				defer ws.CloseNow()
				write := func(m *v2.NodeMessage, futureField bool) {
					t.Helper()
					marshal := proto.Marshal
					if enc.kind == websocket.MessageText {
						marshal = pj.Marshal
					}
					b, err := marshal(m)
					if err != nil {
						t.Fatal(err)
					}
					if futureField && enc.kind == websocket.MessageText {
						b = append(b[:len(b)-1], []byte(`,"future_field":true}`)...)
					}
					if err := ws.Write(ctx, enc.kind, b); err != nil {
						t.Fatal(err)
					}
				}
				read := func() *v2.GatewayMessage {
					t.Helper()
					typ, b, err := ws.Read(ctx)
					if err != nil || typ != enc.kind {
						t.Fatalf("read returned type %v, error %v", typ, err)
					}
					m := &v2.GatewayMessage{}
					unmarshal := proto.Unmarshal
					if typ == websocket.MessageText {
						unmarshal = protojson.Unmarshal
					}
					if err := unmarshal(b, m); err != nil {
						t.Fatal(err)
					}
					return m
				}
				write(&v2.NodeMessage{Msg: &v2.NodeMessage_Hello{Hello: &v2.Hello{
					NodeId: "device", BusinessLine: "test", EndUser: "user", ClientOnly: true, StreamFeatures: tc.offer,
				}}}, tc.want != nil)
				welcome := read().GetWelcome()
				if welcome.GetNodeId() != "device" || !proto.Equal(welcome.GetStreamFeatures(), tc.want) {
					t.Fatalf("welcome = %v, want features %v", welcome, tc.want)
				}
				write(&v2.NodeMessage{Msg: &v2.NodeMessage_CallStart{CallStart: &v2.CallStart{CallId: "call"}}}, tc.want != nil)
				if event := read().GetCallEvent(); event.GetCallId() != "call" || event.GetError() == nil {
					t.Fatalf("following frame not handled: %v", event)
				}
			})
		}
	}
}

func TestReceivePlaybackAckRequiresNegotiation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		features *v2.StreamFeatures
		wantAck  bool
	}{
		{name: "legacy"},
		{name: "negotiated", features: &v2.StreamFeatures{Version: 1, RenderedSampleAck: true}, wantAck: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			forwarded := make(chan bool, 1)
			srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ws, err := websocket.Accept(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer ws.CloseNow()
				c := &conn{ws: ws, features: tc.features}
				sawAck := false
				_ = (&Gateway{}).receive(ctx, c, &node.Conn{ClientOnly: true}, func(m *v2.NodeMessage) bool {
					switch m.GetMsg().(type) {
					case *v2.NodeMessage_PlaybackAck:
						sawAck = true
					case *v2.NodeMessage_Subscribe:
						// 后续帧到达处理器时，ACK 已经被转发或丢弃。
						forwarded <- sawAck
					}
					return true
				})
			}))
			ws, _, err := dialGateway(ctx, srv)
			if err != nil {
				t.Fatal(err)
			}
			defer ws.CloseNow()
			for _, m := range []*v2.NodeMessage{
				{Msg: &v2.NodeMessage_PlaybackAck{PlaybackAck: &v2.PlaybackAck{StreamId: "stream", Generation: 1, AckSeq: 1, PlayedThrough: proto.Uint64(0)}}},
				{Msg: &v2.NodeMessage_Subscribe{Subscribe: &v2.Subscribe{SessionId: "session"}}},
			} {
				b, err := proto.Marshal(m)
				if err != nil {
					t.Fatal(err)
				}
				if err := ws.Write(ctx, websocket.MessageBinary, b); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case got := <-forwarded:
				if got != tc.wantAck {
					t.Fatalf("forwarded PlaybackAck = %v, want %v", got, tc.wantAck)
				}
			case <-ctx.Done():
				t.Fatal("following subscription did not reach the channel handler")
			}
		})
	}
}

func TestTextGenerationOnWebSocket(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const sid = "ses_v1_000_000_s1"
	st := &session.State{SessionID: sid}
	store := &session.Store{Log: memlog.New(), Clock: clock.Real{}, IDs: ids.Sequential("event")}
	if err := store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: "user", Target: &v2.TargetRef{TargetId: "t", Version: "1"}}}}); err != nil {
		t.Fatal(err)
	}
	bus := live.NewMemBus()
	srv := httptest.NewTestServer(t, &Gateway{Hub: &node.Hub{Auth: node.InsecureDevAuth{}},
		Channel: &channel.Handler{Service: &service.Service{Store: store}, Live: bus}})
	ws, _, err := dialGateway(ctx, srv)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	send := func(m *v2.NodeMessage) {
		t.Helper()
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := ws.Write(ctx, websocket.MessageBinary, b); err != nil {
			t.Fatal(err)
		}
	}
	read := func() *v2.GatewayMessage {
		t.Helper()
		_, b, err := ws.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		m := &v2.GatewayMessage{}
		if err := proto.Unmarshal(b, m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	hello := &v2.Hello{NodeId: "device", BusinessLine: "bl", EndUser: "user", ClientOnly: true, StreamFeatures: &v2.StreamFeatures{Version: 1}}
	send(&v2.NodeMessage{Msg: &v2.NodeMessage_Hello{Hello: hello}})
	if w := read().GetWelcome(); w == nil {
		t.Fatal("缺少 Welcome")
	}
	send(&v2.NodeMessage{Msg: &v2.NodeMessage_Subscribe{Subscribe: &v2.Subscribe{SessionId: sid}}})
	if got := read(); got.GetEvent().GetSessionCreated() == nil {
		t.Fatalf("缺少事件 %v", got)
	}
	first := live.Delta{SessionID: sid, ExecID: "r", StreamID: "r", ExecEpoch: 1, Generation: 1<<32 | 1, ChunkSeq: 1, Text: "first"}
	next := first
	next.Generation, next.Text = first.Generation+1, "next"
	for _, d := range []live.Delta{first, next} {
		bus.Publish(d)
		got := read().GetDelta()
		if got.GetText() != d.Text || got.GetGeneration() != d.Generation || got.GetChunkSeq() != 1 || got.GetStreamId() != "r" {
			t.Fatalf("代次帧 %v", got)
		}
	}
	bus.Publish(first.Cancel("interrupted"))
	bus.Publish(next.Cancel("moderation"))
	for _, d := range []live.Delta{first, next} {
		got := read().GetStreamCancelled()
		if got.GetStreamId() != "r" || got.GetGeneration() != d.Generation || got.GetCancelId() != d.Cancel("").CancelID {
			t.Fatalf("取消帧 %v", got)
		}
	}
}
