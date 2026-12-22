package wsgateway

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/channel"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/live"
	"yanshi/internal/node"
	"yanshi/internal/service"
	"yanshi/internal/session"
)

func preP3GatewayDescriptor(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	// 从提交 914ee55 的生成代码提取原始 event.proto 和 node.proto 描述符。
	f, err := os.Open("testdata/pre_p3_descriptors.pb.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	b, err := io.ReadAll(z)
	if err != nil {
		t.Fatal(err)
	}
	set := &descriptorpb.FileDescriptorSet{}
	if err := proto.Unmarshal(b, set); err != nil {
		t.Fatal(err)
	}
	set.File = append(set.File, protodesc.ToFileDescriptorProto((&timestamppb.Timestamp{}).ProtoReflect().Descriptor().ParentFile()))
	files, err := protodesc.NewFiles(set)
	if err != nil {
		t.Fatal(err)
	}
	d, err := files.FindDescriptorByName("yanshi.v1.GatewayMessage")
	if err != nil {
		t.Fatal(err)
	}
	return d.(protoreflect.MessageDescriptor)
}

func TestStreamHandshake(t *testing.T) {
	legacy := preP3GatewayDescriptor(t)
	g := &Gateway{Hub: &node.Hub{Auth: node.InsecureDevAuth{}}, Channel: &channel.Handler{}}
	srv := httptest.NewServer(g)
	defer srv.Close()
	for _, enc := range []struct {
		name string
		kind websocket.MessageType
	}{
		{"binary", websocket.MessageBinary},
		{"protojson", websocket.MessageText},
	} {
		for _, tc := range []struct {
			name  string
			offer *v1.StreamFeatures
			want  *v1.StreamFeatures
		}{
			{name: "legacy"},
			{name: "zero-version", offer: &v1.StreamFeatures{ReceivedAck: true, RenderedSampleAck: true}},
			{name: "receive-only", offer: &v1.StreamFeatures{Version: 2, ReceivedAck: true}, want: &v1.StreamFeatures{Version: 1, ReceivedAck: true}},
			{name: "rendered-only", offer: &v1.StreamFeatures{Version: 1, RenderedSampleAck: true}, want: &v1.StreamFeatures{Version: 1, RenderedSampleAck: true}},
		} {
			t.Run(enc.name+"/"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer ws.CloseNow()
				write := func(m *v1.NodeMessage, futureField bool) {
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
				read := func() *v1.GatewayMessage {
					t.Helper()
					typ, b, err := ws.Read(ctx)
					if err != nil || typ != enc.kind {
						t.Fatalf("read returned type %v, error %v", typ, err)
					}
					m := &v1.GatewayMessage{}
					unmarshal := proto.Unmarshal
					if typ == websocket.MessageText {
						unmarshal = protojson.Unmarshal
					}
					if tc.want == nil {
						if err := unmarshal(b, dynamicpb.NewMessage(legacy)); err != nil {
							t.Fatalf("pre-P3 gateway decode: %v", err)
						}
					}
					if err := unmarshal(b, m); err != nil {
						t.Fatal(err)
					}
					return m
				}
				write(&v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: &v1.Hello{
					NodeId: "device", BusinessLine: "test", EndUser: "user", ClientOnly: true, StreamFeatures: tc.offer,
				}}}, tc.want != nil)
				welcome := read().GetWelcome()
				if welcome.GetNodeId() != "device" || !proto.Equal(welcome.GetStreamFeatures(), tc.want) {
					t.Fatalf("welcome = %v, want features %v", welcome, tc.want)
				}
				write(&v1.NodeMessage{Msg: &v1.NodeMessage_CallStart{CallStart: &v1.CallStart{CallId: "call"}}}, tc.want != nil)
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
		features *v1.StreamFeatures
		wantAck  bool
	}{
		{name: "legacy"},
		{name: "negotiated", features: &v1.StreamFeatures{Version: 1, RenderedSampleAck: true}, wantAck: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			forwarded := make(chan bool, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ws, err := websocket.Accept(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer ws.CloseNow()
				c := &conn{ws: ws, features: tc.features}
				sawAck := false
				_ = (&Gateway{}).receive(ctx, c, &node.Conn{ClientOnly: true}, func(m *v1.NodeMessage) bool {
					switch m.GetMsg().(type) {
					case *v1.NodeMessage_PlaybackAck:
						sawAck = true
					case *v1.NodeMessage_Subscribe:
						// 后续帧到达处理器时，ACK 已经被转发或丢弃。
						forwarded <- sawAck
					}
					return true
				})
			}))
			defer srv.Close()
			ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer ws.CloseNow()
			for _, m := range []*v1.NodeMessage{
				{Msg: &v1.NodeMessage_PlaybackAck{PlaybackAck: &v1.PlaybackAck{StreamId: "stream", Generation: 1, AckSeq: 1, PlayedThrough: proto.Uint64(0)}}},
				{Msg: &v1.NodeMessage_Subscribe{Subscribe: &v1.Subscribe{SessionId: "session"}}},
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

func TestLegacyStreamEncoding(t *testing.T) {
	legacy := preP3GatewayDescriptor(t)
	call := func(e *v1.CallEvent) *v1.GatewayMessage {
		e.CallId = "call"
		return &v1.GatewayMessage{Msg: &v1.GatewayMessage_CallEvent{CallEvent: e}}
	}
	for _, tc := range []struct {
		name string
		full *v1.GatewayMessage
		want *v1.GatewayMessage
	}{
		{"welcome", &v1.GatewayMessage{Msg: &v1.GatewayMessage_Welcome{Welcome: &v1.Welcome{NodeId: "device", StreamFeatures: &v1.StreamFeatures{Version: 1}}}},
			&v1.GatewayMessage{Msg: &v1.GatewayMessage_Welcome{Welcome: &v1.Welcome{NodeId: "device"}}}},
		{"delta", &v1.GatewayMessage{Msg: &v1.GatewayMessage_Delta{Delta: &v1.LiveDelta{RunId: "run", Text: "hi", Generation: 1, ChunkSeq: 1, StreamId: "run"}}},
			&v1.GatewayMessage{Msg: &v1.GatewayMessage_Delta{Delta: &v1.LiveDelta{RunId: "run", Text: "hi"}}}},
		{"ready", call(&v1.CallEvent{Kind: &v1.CallEvent_Ready{Ready: &v1.CallReady{Voice: "v", StreamId: "stream", EffectiveFeatures: &v1.StreamFeatures{Version: 1}}}}),
			call(&v1.CallEvent{Kind: &v1.CallEvent_Ready{Ready: &v1.CallReady{Voice: "v"}}})},
		{"audio", call(&v1.CallEvent{Kind: &v1.CallEvent_Audio{Audio: &v1.CallOutputAudio{Pcm: []byte{1, 2}, ResponseId: "r", Generation: 1, ChunkSeq: 2, StartSample: 3, EndSample: 4}}}),
			call(&v1.CallEvent{Kind: &v1.CallEvent_Audio{Audio: &v1.CallOutputAudio{Pcm: []byte{1, 2}, ResponseId: "r"}}})},
		{"text", call(&v1.CallEvent{Kind: &v1.CallEvent_Text{Text: &v1.CallText{Text: "hi", Generation: 1, ChunkSeq: 1, AlignStartSample: proto.Uint64(0), AlignEndSample: proto.Uint64(8)}}}),
			call(&v1.CallEvent{Kind: &v1.CallEvent_Text{Text: &v1.CallText{Text: "hi"}}})},
		{"done", call(&v1.CallEvent{Kind: &v1.CallEvent_ResponseDone{ResponseDone: &v1.CallResponseDone{ResponseId: "r", Generation: 1, TotalChunks: 2, TotalSamples: 4}}}),
			call(&v1.CallEvent{Kind: &v1.CallEvent_ResponseDone{ResponseDone: &v1.CallResponseDone{ResponseId: "r"}}})},
		{name: "cancelled", full: &v1.GatewayMessage{Msg: &v1.GatewayMessage_StreamCancelled{StreamCancelled: &v1.StreamCancelled{StreamId: "stream", Generation: 1}}}},
		{name: "evidence", full: &v1.GatewayMessage{Msg: &v1.GatewayMessage_Event{Event: &v1.Event{
			Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: &v1.StreamEvidenceRecorded{EvidenceVersion: 1}},
		}}}},
		{name: "stream tool", full: &v1.GatewayMessage{Msg: &v1.GatewayMessage_Event{Event: &v1.Event{
			Payload: &v1.Event_StreamToolRequested{StreamToolRequested: &v1.StreamToolRequested{StreamId: "stream", Generation: 1, ProviderToolCallId: "tool-call"}},
		}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := proto.CloneOf(tc.full)
			for _, c := range []*conn{{}, {text: true}} {
				typ, b, err := c.encode(tc.full)
				if err != nil {
					t.Fatal(err)
				}
				if tc.want == nil {
					if b != nil {
						t.Fatalf("legacy connection received a new frame: %s", b)
					}
					continue
				}
				unmarshal := proto.Unmarshal
				if typ == websocket.MessageText {
					unmarshal = protojson.Unmarshal
				}
				if err := unmarshal(b, dynamicpb.NewMessage(legacy)); err != nil {
					t.Fatalf("strict pre-P3 decode: %v", err)
				}
				got := &v1.GatewayMessage{}
				if err := unmarshal(b, got); err != nil || !proto.Equal(got, tc.want) {
					t.Fatalf("got %v, want %v, err %v", got, tc.want, err)
				}
			}
			c := &conn{text: true, features: &v1.StreamFeatures{Version: 1}}
			_, b, err := c.encode(tc.full)
			if err != nil {
				t.Fatal(err)
			}
			got := &v1.GatewayMessage{}
			if err := protojson.Unmarshal(b, got); err != nil || !proto.Equal(got, original) || !proto.Equal(tc.full, original) {
				t.Fatalf("negotiated frame %v, original %v, err %v", got, original, err)
			}
		})
	}
}

func TestTextGenerationOnWebSocket(t *testing.T) {
	for _, upgraded := range []bool{false, true} {
		t.Run(fmt.Sprint(upgraded), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			const sid = "ses_v1_000_000_s1"
			st := &session.State{SessionID: sid}
			store := &session.Store{Log: memlog.New(), Clock: clock.Real{}, IDs: ids.Sequential("event")}
			if err := store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "user"}}}); err != nil {
				t.Fatal(err)
			}
			bus := live.NewMemBus()
			srv := httptest.NewServer(&Gateway{Hub: &node.Hub{Auth: node.InsecureDevAuth{}},
				Channel: &channel.Handler{Service: &service.Service{Store: store}, Live: bus}})
			defer srv.Close()
			ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer ws.CloseNow()
			send := func(m *v1.NodeMessage) {
				t.Helper()
				b, err := proto.Marshal(m)
				if err != nil {
					t.Fatal(err)
				}
				if err := ws.Write(ctx, websocket.MessageBinary, b); err != nil {
					t.Fatal(err)
				}
			}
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
			hello := &v1.Hello{NodeId: "device", BusinessLine: "bl", EndUser: "user", ClientOnly: true}
			if upgraded {
				hello.StreamFeatures = &v1.StreamFeatures{Version: 1}
			}
			send(&v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: hello}})
			if w := read().GetWelcome(); w == nil {
				t.Fatal("缺少 Welcome")
			}
			send(&v1.NodeMessage{Msg: &v1.NodeMessage_Subscribe{Subscribe: &v1.Subscribe{SessionId: sid}}})
			if got := read(); got.GetEvent().GetSessionCreated() == nil {
				t.Fatalf("缺少事件 %v", got)
			}
			first := live.Delta{SessionID: sid, RunID: "r", StreamID: "r", Attempt: 1, Generation: 1<<32 | 1, ChunkSeq: 1, Text: "first"}
			next := first
			next.Generation, next.Text = first.Generation+1, "next"
			for _, d := range []live.Delta{first, next} {
				bus.Publish(d)
				got := read().GetDelta()
				if got.GetText() != d.Text {
					t.Fatalf("文本帧 %v", got)
				}
				if upgraded && (got.GetGeneration() != d.Generation || got.GetChunkSeq() != 1 || got.GetStreamId() != "r") {
					t.Fatalf("代次帧 %v", got)
				}
				if !upgraded && (got.GetGeneration() != 0 || got.GetChunkSeq() != 0 || got.GetStreamId() != "") {
					t.Fatalf("旧形状 %v", got)
				}
			}
			bus.Publish(first.Cancel("interrupted"))
			bus.Publish(next.Cancel("moderation"))
			if upgraded {
				for _, d := range []live.Delta{first, next} {
					got := read().GetStreamCancelled()
					if got.GetStreamId() != "r" || got.GetGeneration() != d.Generation || got.GetCancelId() != d.Cancel("").CancelID {
						t.Fatalf("取消帧 %v", got)
					}
				}
			} else {
				// 同 after_seq 的旧代如果误清草稿，会多出一帧 end。
				if got := read().GetDelta(); !got.GetEnd() || got.GetGeneration() != 0 || got.GetRunId() != "r" {
					t.Fatalf("旧端未停稿 %v", got)
				}
				next.Generation++
				next.Text = "after"
				bus.Publish(next)
				if got := read().GetDelta(); got.GetText() != "after" || got.GetEnd() {
					t.Fatalf("旧代多发了停止帧 %v", got)
				}
			}
		})
	}
}
