package yanshi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

type callView struct {
	events  chan []byte
	cancels chan callCancel
}

type callCancel struct {
	id   string
	data []byte
}

func (v callView) OnCallEvent(event []byte) { v.events <- event }

func (v callView) OnCallCancelled(id string, cancel []byte) { v.cancels <- callCancel{id, cancel} }

func waitCall[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

func TestMobileCallPlaybackBridge(t *testing.T) {
	for _, rendered := range []bool{true, false} {
		name := "rendered"
		if !rendered {
			name = "receive-only"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			connected := make(chan *websocket.Conn, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ws, err := websocket.Accept(w, r, nil)
				if err != nil {
					return
				}
				defer ws.CloseNow()
				connected <- ws
				<-ctx.Done()
			}))
			t.Cleanup(func() {
				cancel()
				server.Close()
			})

			c := NewClient(&Config{URL: "ws" + strings.TrimPrefix(server.URL, "http"), NodeID: "mobile", RenderedSampleAck: true})
			if err := c.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(c.Stop)
			ws := waitCall(t, ctx, connected)
			read := func() *v2.NodeMessage {
				t.Helper()
				_, b, err := ws.Read(ctx)
				if err != nil {
					t.Fatal(err)
				}
				m := &v2.NodeMessage{}
				if err := proto.Unmarshal(b, m); err != nil {
					t.Fatal(err)
				}
				return m
			}
			write := func(msg *v2.GatewayMessage) {
				t.Helper()
				if err := ws.Write(ctx, websocket.MessageBinary, marshal(msg)); err != nil {
					t.Fatal(err)
				}
			}

			hello := read().GetHello()
			if !hello.GetStreamFeatures().GetRenderedSampleAck() {
				t.Fatalf("missing player offer: %v", hello)
			}
			features := &v2.StreamFeatures{Version: 1, ReceivedAck: true, RenderedSampleAck: rendered}
			write(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Welcome{Welcome: &v2.Welcome{StreamFeatures: features}}})

			view := callView{events: make(chan []byte, 8), cancels: make(chan callCancel, 1)}
			type result struct {
				id  string
				err error
			}
			ready := make(chan result, 1)
			go func() {
				id, err := c.StartCall("s", true, 3000, view)
				ready <- result{id, err}
			}()
			start := read().GetCallStart()
			if start == nil || !proto.Equal(start.GetPlayerFeatures(), features) {
				t.Fatalf("wrong CallStart: %v", start)
			}
			id := start.GetCallId()
			event := func(e *v2.CallEvent) {
				t.Helper()
				e.CallId = id
				write(&v2.GatewayMessage{Msg: &v2.GatewayMessage_CallEvent{CallEvent: e}})
			}
			next := func() *v2.CallEvent {
				t.Helper()
				e := &v2.CallEvent{}
				if err := proto.Unmarshal(waitCall(t, ctx, view.events), e); err != nil {
					t.Fatal(err)
				}
				if e.GetCallId() != id {
					t.Fatalf("callback for a different Call: %v", e)
				}
				return e
			}
			event(&v2.CallEvent{Kind: &v2.CallEvent_Ready{Ready: &v2.CallReady{StreamId: "voice", EffectiveFeatures: features}}})
			if got := waitCall(t, ctx, ready); got.err != nil || got.id != id || next().GetReady().GetStreamId() != "voice" {
				t.Fatalf("start = %+v, Call ID = %s", got, id)
			}
			pcm := []byte{1, 0, 2, 0, 3, 0, 4, 0}
			audio := &v2.CallOutputAudio{Pcm: pcm, Generation: 2, ChunkSeq: 1, EndSample: 4}
			event(&v2.CallEvent{Kind: &v2.CallEvent_Audio{Audio: audio}})
			if !proto.Equal(next().GetAudio(), audio) {
				t.Fatal("PCM did not reach the native callback")
			}
			if c.ReportCallConsumed("other", 2, 1) || c.ReportCallConsumed(id, -1, 1) ||
				c.ReportCallConsumed(id, 2, -1) || c.ReportCallConsumed(id, 2, 5) || c.CallPlaybackDrained(id, 2) ||
				c.ReportCallConsumed(id, 2, 3) != rendered {
				t.Fatal("invalid playback report or negotiated capability mismatch")
			}

			event(&v2.CallEvent{Kind: &v2.CallEvent_ResponseDone{ResponseDone: &v2.CallResponseDone{
				Generation: 2, TotalChunks: 1, TotalSamples: 4,
			}}})
			if next().GetResponseDone() == nil {
				t.Fatal("missing ResponseDone")
			}
			if rendered {
				stop := &v2.StreamCancelled{StreamId: "voice", Generation: 2, CancelId: "cancel"}
				write(&v2.GatewayMessage{Msg: &v2.GatewayMessage_StreamCancelled{StreamCancelled: stop}})
				got := waitCall(t, ctx, view.cancels)
				actual := &v2.StreamCancelled{}
				if err := proto.Unmarshal(got.data, actual); err != nil || got.id != id || !proto.Equal(actual, stop) {
					t.Fatalf("cancel callback = %s %v, error %v", got.id, actual, err)
				}
				if !c.CallPlaybackStopped(id, 2) {
					t.Fatal("valid stop rejected")
				}
			} else if !c.CallPlaybackDrained(id, 2) {
				t.Fatal("valid drain rejected")
			}
			if err := c.HangupCall(id); err != nil {
				t.Fatal(err)
			}
			for {
				m := read()
				ack := m.GetPlaybackAck()
				if ack == nil {
					t.Fatalf("expected final ACK before hangup, got %v", m)
				}
				if !ack.GetFinal() {
					continue
				}
				if ack.GetReceivedThrough() != 4 || (ack.PlayedThrough != nil) != rendered ||
					(rendered && (ack.GetPlayedThrough() != 3 || ack.GetCancelId() != "cancel" || ack.StopElapsedUs == nil)) {
					t.Fatalf("unexpected terminal evidence: %v", ack)
				}
				break
			}
			if ctl := read().GetCallControl(); ctl.GetAction() != v2.CallAction_CALL_ACTION_HANGUP {
				t.Fatalf("expected hangup after ACK, got %v", ctl)
			}
		})
	}
}
