package nodesdk

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func readStreamVector(t *testing.T, name string, m proto.Message) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "testdata", "stream-sdk", name+".bin"))
	if err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(b, m); err != nil {
		t.Fatal(err)
	}
}

func nodeVector(t *testing.T, name string) *v2.NodeMessage {
	t.Helper()
	m := &v2.NodeMessage{}
	readStreamVector(t, "node-"+name, m)
	return m
}

type streamGateway struct {
	t    *testing.T
	ctx  context.Context
	conn *websocket.Conn
}

func newStreamGateway(t *testing.T, rendered bool) (*Client, streamGateway) {
	t.Helper()
	c, next := streamNetwork(t, rendered, false)
	return c, next()
}

func streamNetwork(t *testing.T, rendered, reconnect bool) (*Client, func() streamGateway) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	connected := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
		srv.Close()
	})
	c := NewClient(Config{URL: "ws" + strings.TrimPrefix(srv.URL, "http"), NodeID: "d", RenderedSampleAck: rendered})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		if reconnect {
			_ = c.Run(ctx)
		} else {
			_, _ = c.session(ctx)
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
	})
	return c, func() streamGateway {
		return streamGateway{t, ctx, waitStream(t, ctx, connected)}
	}
}

func waitStream[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case msg := <-ch:
		return msg
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

func (g streamGateway) write(m *v2.GatewayMessage) {
	g.t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		g.t.Fatal(err)
	}
	if err := g.conn.Write(g.ctx, websocket.MessageBinary, b); err != nil {
		g.t.Fatal(err)
	}
}

func (g streamGateway) vector(name, callID string) {
	g.t.Helper()
	m := &v2.GatewayMessage{}
	readStreamVector(g.t, "gateway-"+name, m)
	if callID != "" {
		m.GetCallEvent().CallId = callID
	}
	g.write(m)
}

func (g streamGateway) read() *v2.NodeMessage {
	g.t.Helper()
	_, b, err := g.conn.Read(g.ctx)
	if err != nil {
		g.t.Fatal(err)
	}
	m := &v2.NodeMessage{}
	if err := proto.Unmarshal(b, m); err != nil {
		g.t.Fatal(err)
	}
	return m
}

func (g streamGateway) hello(name string) {
	g.t.Helper()
	got := g.read().GetHello()
	if got != nil {
		got.SdkVersion = ""
	}
	if want := nodeVector(g.t, name).GetHello(); !proto.Equal(got, want) {
		g.t.Fatalf("Hello = %v, want %v", got, want)
	}
	got.StreamFeatures = nil
	if legacy := nodeVector(g.t, "hello-legacy").GetHello(); !proto.Equal(got, legacy) {
		g.t.Fatalf("Hello legacy fields = %v, want %v", got, legacy)
	}
}

func (g streamGateway) call(c *Client, h CallHandler, variant string, wantRendered bool) *Call {
	g.t.Helper()
	type result struct {
		call *Call
		err  error
	}
	started := make(chan result, 1)
	go func() {
		call, err := c.StartCall(g.ctx, "s", h)
		started <- result{call, err}
	}()
	start := g.read().GetCallStart()
	if start == nil || start.GetPlayerFeatures().GetRenderedSampleAck() != wantRendered ||
		(start.GetPlayerFeatures() == nil) != (variant == "legacy") {
		g.t.Fatalf("unexpected CallStart: %v", start)
	}
	g.vector("ready-"+variant, start.GetCallId())
	r := waitStream(g.t, g.ctx, started)
	if r.err != nil {
		g.t.Fatal(r.err)
	}
	return r.call
}

type streamDraft struct {
	delta  chan *v2.LiveDelta
	cancel chan *v2.StreamCancelled
}

func (s streamDraft) OnEvent(*v2.Event)                       {}
func (s streamDraft) OnEnded(string)                          {}
func (s streamDraft) OnDelta(d *v2.LiveDelta)                 { s.delta <- d }
func (s streamDraft) OnStreamCancelled(d *v2.StreamCancelled) { s.cancel <- d }

func TestCallsWithLegacyStreamVectors(t *testing.T) {
	c, g := newStreamGateway(t, false)
	h := streamDraft{make(chan *v2.LiveDelta, 8), make(chan *v2.StreamCancelled, 8)}
	defer c.Subscribe("s", 0, h)()
	g.hello("hello-receive")
	g.vector("welcome-legacy", "")
	if g.read().GetSubscribe().GetSessionId() != "s" {
		t.Fatal("missing subscription")
	}
	g.vector("draft-legacy", "")
	g.vector("cancel-draft", "")
	g.vector("draft-end-legacy", "")
	if d := waitStream(t, g.ctx, h.delta); d.GetGeneration() != 0 || d.GetText() != "old protocol" {
		t.Fatalf("unexpected legacy delta %v", d)
	}
	if !waitStream(t, g.ctx, h.delta).GetEnd() || len(h.cancel) != 0 {
		t.Fatal("legacy end was not delivered or cancellation was delivered")
	}
	events := make(chan *v2.CallEvent, 12)
	call := g.call(c, CallHandler{OnEvent: func(_ *Call, e *v2.CallEvent) { events <- e }}, "legacy", false)
	for _, name := range []string{"audio-legacy", "speech-legacy", "done-legacy"} {
		g.vector(name, call.ID())
	}
	if waitStream(t, g.ctx, events).GetReady().GetOutputSampleRate() != 24000 ||
		len(waitStream(t, g.ctx, events).GetAudio().GetPcm()) != 8 ||
		waitStream(t, g.ctx, events).GetSpeech() == nil ||
		waitStream(t, g.ctx, events).GetResponseDone().GetResponseId() != "answer" {
		t.Fatal("legacy Call events changed")
	}
	if call.ReportConsumed(1, 0) {
		t.Fatal("legacy playback reported evidence")
	}
	if err := call.Interrupt(g.ctx); err != nil {
		t.Fatal(err)
	}
	ctrl := g.read().GetCallControl()
	if ctrl != nil {
		ctrl.CallId = "fixture-call"
	}
	if want := nodeVector(t, "interrupt-legacy").GetCallControl(); !proto.Equal(ctrl, want) {
		t.Fatalf("Interrupt = %v, want %v", ctrl, want)
	}
}

func TestCallsWithModernStreamVectors(t *testing.T) {
	c, g := newStreamGateway(t, true)
	d := streamDraft{make(chan *v2.LiveDelta, 12), make(chan *v2.StreamCancelled, 12)}
	defer c.Subscribe("s", 0, d)()
	g.hello("hello-modern")
	g.vector("welcome-modern", "")
	if g.read().GetSubscribe().GetSessionId() != "s" {
		t.Fatal("missing subscription")
	}
	for _, name := range []string{"draft-first", "draft-second", "draft-old-end", "draft-old-delta", "cancel-draft", "draft-cancelled"} {
		g.vector(name, "")
	}
	if got := waitStream(t, g.ctx, d.delta); got.GetText() != "first" {
		t.Fatal(got)
	}
	if got := waitStream(t, g.ctx, d.delta); got.GetText() != "second" {
		t.Fatal(got)
	}
	if got := waitStream(t, g.ctx, d.cancel); got.GetStreamId() != "run" || got.GetGeneration() != 1<<32|2 {
		t.Fatal(got)
	}

	g.write(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Delta{Delta: &v2.LiveDelta{
		SessionId: "s", ExecId: "run", Generation: 1<<32 | 3, ChunkSeq: 1, Text: "malformed",
	}}})
	events, cancels := make(chan *v2.CallEvent, 32), make(chan *v2.StreamCancelled, 8)
	call := g.call(c, CallHandler{
		RenderedSampleAck: true,
		OnEvent:           func(_ *Call, e *v2.CallEvent) { events <- e },
		OnCancelled:       func(_ *Call, cancel *v2.StreamCancelled) { cancels <- cancel },
	}, "modern", true)
	if waitStream(t, g.ctx, events).GetReady() == nil || len(d.delta) != 0 {
		t.Fatal("ready missing or late draft delivered")
	}
	frame := func(name string) { g.vector(name, call.ID()) }
	for _, name := range []string{"text-current", "text-duplicate", "audio-old", "text-old", "done-old", "audio-first", "audio-third"} {
		frame(name)
	}
	if waitStream(t, g.ctx, events).GetText().GetText() != "current" ||
		waitStream(t, g.ctx, events).GetAudio().GetChunkSeq() != 1 {
		t.Fatal("received old-generation event, duplicate text, or unordered audio")
	}
	expectAck := func(name string, stopped bool) {
		t.Helper()
		want := nodeVector(t, name).GetPlaybackAck()
		got := g.read().GetPlaybackAck()
		if stopped && got != nil {
			if got.StopElapsedUs == nil || got.GetStopElapsedUs() == 0 {
				t.Fatalf("missing monotonic stop time: %v", got)
			}
			// TS uses a fake clock. Go uses a real monotonic clock.
			want.StopElapsedUs = got.StopElapsedUs
		}
		if !proto.Equal(got, want) {
			t.Fatalf("%s: ack = %v, want %v", name, got, want)
		}
	}
	expectAck("ack-received", false)
	if call.PlaybackDrained(2) {
		t.Fatal("premature drain")
	}
	frame("done-current")
	if waitStream(t, g.ctx, events).GetAudio().GetChunkSeq() != 3 ||
		waitStream(t, g.ctx, events).GetResponseDone().GetGeneration() != 2 {
		t.Fatal("missing playable chunk or done")
	}
	expectAck("ack-done", false)
	if call.ReportConsumed(2, 9) {
		t.Fatal("reported playback across a gap")
	}
	g.vector("cancel-voice", "")
	frame("text-late")
	if waitStream(t, g.ctx, cancels).GetCancelId() != "cancel-voice" || !call.ReportConsumed(2, 0) {
		t.Fatal("cancel missing or explicit zero consumption rejected")
	}
	expectAck("ack-zero", false)
	if !call.ReportConsumed(2, 3) || !call.PlaybackStopped(2) {
		t.Fatal("final stop rejected")
	}
	expectAck("ack-final", true)
	if call.ReportConsumed(2, 4) {
		t.Fatal("playback after final accepted")
	}

	for _, name := range []string{"audio-next-third", "audio-next-first", "audio-next-first", "audio-next-second"} {
		frame(name)
	}
	var ordered []uint64
	for range 3 {
		ordered = append(ordered, waitStream(t, g.ctx, events).GetAudio().GetChunkSeq())
	}
	if !reflect.DeepEqual(ordered, []uint64{1, 2, 3}) {
		t.Fatalf("media not ordered or late text delivered: %v", ordered)
	}
	if err := call.Interrupt(g.ctx); err != nil {
		t.Fatal(err)
	}
	cancel := waitStream(t, g.ctx, cancels)
	ctrl := g.read().GetCallControl()
	if ctrl == nil || ctrl.GetCancelId() == "" || ctrl.GetCancelId() != cancel.GetCancelId() {
		t.Fatalf("control does not match local cancel: %v, %v", ctrl, cancel)
	}
	ctrl.CallId, ctrl.CancelId = "fixture-call", "cancel-local"
	if want := nodeVector(t, "interrupt-modern").GetCallControl(); !proto.Equal(ctrl, want) {
		t.Fatalf("Interrupt = %v, want %v", ctrl, want)
	}
	g.write(&v2.GatewayMessage{Msg: &v2.GatewayMessage_StreamCancelled{StreamCancelled: cancel}})
	if !call.PlaybackStopped(3) {
		t.Fatal("local stop rejected")
	}
	ack := g.read().GetPlaybackAck()
	if ack == nil || ack.GetFinal() || ack.PlayedThrough != nil || ack.GetReceivedThrough() != 12 ||
		ack.GetAckSeq() != 1 || ack.GetCancelId() != cancel.GetCancelId() || len(cancels) != 0 {
		t.Fatalf("unexpected stop ACK or double cancellation: %v", ack)
	}
}

func TestCallPlayerCanNarrowStreamOffer(t *testing.T) {
	for _, welcome := range []string{"modern", "receive"} {
		t.Run(welcome, func(t *testing.T) {
			c, g := newStreamGateway(t, true)
			g.hello("hello-modern")
			g.vector("welcome-"+welcome, "")
			handler := CallHandler{}
			ready := "receive"
			if welcome == "receive" {
				handler = renderedCallHandler(nil)
				ready = "modern"
			}
			call := g.call(c, handler, ready, false)
			g.vector("audio-first", call.ID())
			if call.ReportConsumed(2, 0) {
				t.Fatal("reported unnegotiated consumption")
			}
			ack := g.read().GetPlaybackAck()
			if ack.GetReceivedThrough() != 4 || ack.PlayedThrough != nil {
				t.Fatalf("unexpected receive-only ACK: %v", ack)
			}
		})
	}
}

func renderedCallHandler(events chan<- *v2.CallEvent) CallHandler {
	return CallHandler{
		RenderedSampleAck: true,
		OnEvent: func(_ *Call, e *v2.CallEvent) {
			if events != nil {
				events <- e
			}
		},
		OnCancelled: func(*Call, *v2.StreamCancelled) {},
	}
}

func TestCallAckStateIsIsolatedAcrossConnections(t *testing.T) {
	c, next := streamNetwork(t, true, true)
	g := next()
	g.hello("hello-modern")
	g.vector("welcome-modern", "")
	events := make(chan *v2.CallEvent, 8)
	old := g.call(c, renderedCallHandler(events), "modern", true)
	g.vector("audio-next-first", old.ID())
	waitStream(t, g.ctx, events) // Ready
	if waitStream(t, g.ctx, events).GetAudio() == nil || !old.ReportConsumed(3, 1) {
		t.Fatal("missing original audio or consumption")
	}
	for {
		ack := g.read().GetPlaybackAck()
		if ack == nil || ack.GetGeneration() != 3 {
			t.Fatalf("first connection ACK = %v", ack)
		}
		if ack.GetPlayedThrough() == 1 {
			break
		}
	}
	if !old.ReportConsumed(3, 2) {
		t.Fatal("missing pending consumption")
	}
	if err := g.conn.CloseNow(); err != nil {
		t.Fatal(err)
	}
	if end := waitStream(t, g.ctx, events).GetEnded(); end.GetReason() != "disconnected" {
		t.Fatalf("ended = %v", end)
	}

	g = next()
	g.hello("hello-modern")
	g.vector("welcome-modern", "")
	call := g.call(c, renderedCallHandler(nil), "modern", true)
	if old.ReportConsumed(3, 3) {
		t.Fatal("old call accepted a report after reconnect")
	}
	g.vector("audio-next-first", call.ID())
	ack := g.read().GetPlaybackAck()
	if ack == nil || ack.GetGeneration() != 3 || ack.GetAckSeq() != 1 || ack.PlayedThrough != nil {
		t.Fatalf("ACK leaked from the first connection: %v", ack)
	}
}

func TestTerminalPlaybackAndHangupFlushAcks(t *testing.T) {
	for _, stopped := range []bool{false, true} {
		name := "drained"
		if stopped {
			name = "interrupted"
		}
		t.Run(name, func(t *testing.T) {
			var sent []*v2.NodeMessage
			features := streamOffer(true)
			// 冻结周期回报，直接验证宿主操作返回时的写入顺序。
			tick := time.NewTimer(time.Hour)
			defer tick.Stop()
			call := &Call{
				id: "fixture-call", offer: features, playbacks: map[uint64]*playback{}, timer: tick,
				send: func(_ context.Context, m *v2.NodeMessage) error {
					sent = append(sent, m)
					return nil
				},
			}
			for _, name := range []string{"ready-modern", "audio-first", "audio-next-first", "done-next-first"} {
				m := &v2.GatewayMessage{}
				readStreamVector(t, "gateway-"+name, m)
				call.event(m.GetCallEvent())
			}
			if !call.ReportConsumed(2, 1) || !call.ReportConsumed(3, 4) {
				t.Fatal("consumption rejected")
			}

			if stopped {
				call.handler.OnCancelled = func(call *Call, cancel *v2.StreamCancelled) {
					if !call.PlaybackStopped(cancel.GetGeneration()) {
						t.Fatal("stop rejected")
					}
					if err := call.Hangup(t.Context()); err != nil || len(sent) != 0 {
						t.Fatalf("hangup must follow interrupt: %v, %v", sent, err)
					}
				}
				if err := call.Interrupt(t.Context()); err != nil {
					t.Fatal(err)
				}
				if len(sent) != 4 || sent[0].GetCallControl().GetAction() != v2.CallAction_CALL_ACTION_INTERRUPT {
					t.Fatalf("interrupt was not written first: %v", sent)
				}
				sent = sent[1:]
			} else {
				if !call.PlaybackDrained(3) || len(sent) != 1 {
					t.Fatalf("drain must write its ACK before returning: %v", sent)
				}
				if err := call.Hangup(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if len(sent) != 3 || sent[2].GetCallControl().GetAction() != v2.CallAction_CALL_ACTION_HANGUP {
				t.Fatalf("ACKs must precede hangup: %v", sent)
			}
			byGeneration := map[uint64]*v2.PlaybackAck{}
			for _, msg := range sent[:2] {
				p := msg.GetPlaybackAck()
				byGeneration[p.GetGeneration()] = p
			}
			old, terminal := byGeneration[2], byGeneration[3]
			if old.GetFinal() || old.GetPlayedThrough() != 1 || old.GetCancelId() != "" ||
				!terminal.GetFinal() || terminal.GetPlayedThrough() != 4 || len(terminal.GetMissingChunks()) != 0 ||
				(terminal.GetCancelId() != "") != stopped {
				t.Fatalf("unexpected pending/terminal ACKs: %v", sent)
			}
		})
	}
}
