package e2e

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// 播放器只从交给宿主的 PCM 取样，以源采样位置记下消费的值。
// 连续下界和最大消费位置分别从真值日志计算，跨缺口后两者可以不同。
type goldenPlayer struct {
	mu      sync.Mutex
	latest  uint64
	stopped uint64
	stale   int
	queue   []goldenSample
	played  map[uint64]map[uint64]uint16
}

type goldenSample struct {
	generation, position uint64
	value                uint16
}

func newGoldenPlayer() *goldenPlayer {
	return &goldenPlayer{played: map[uint64]map[uint64]uint16{}}
}

func (p *goldenPlayer) enqueue(e *v2.CallEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	g := max(e.GetAudio().GetGeneration(), e.GetText().GetGeneration())
	// 保留换代时已经排入的样本。若 SDK 或宿主没有应用停播，消费时会直接命中断言。
	p.latest = max(p.latest, g)
	if a := e.GetAudio(); a != nil {
		for i := uint64(0); i < uint64(len(a.GetPcm())/2); i++ {
			p.queue = append(p.queue, goldenSample{g, a.GetStartSample() + i, binary.LittleEndian.Uint16(a.GetPcm()[2*i:])})
		}
	}
}

func (p *goldenPlayer) stop(g uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stopped = max(p.stopped, g)
	keep := p.queue[:0]
	for _, sample := range p.queue {
		if sample.generation > p.stopped {
			keep = append(keep, sample)
		}
	}
	p.queue = keep
}

func (p *goldenPlayer) consume(t *testing.T, n int) []goldenSample {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.queue) < n {
		t.Fatalf("宿主队列有 %d 个采样，要求消费 %d 个", len(p.queue), n)
	}
	consumed := append([]goldenSample(nil), p.queue[:n]...)
	p.queue = p.queue[n:]
	for _, sample := range consumed {
		if sample.generation < p.latest || sample.generation <= p.stopped {
			p.stale++
		}
		played := p.played[sample.generation]
		if played == nil {
			played = map[uint64]uint16{}
			p.played[sample.generation] = played
		}
		if _, exists := played[sample.position]; exists {
			t.Errorf("代次 %d 重播采样 %d", sample.generation, sample.position)
		}
		played[sample.position] = sample.value
	}
	return consumed
}

func (p *goldenPlayer) prefix(g uint64) uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := uint64(0); ; i++ {
		if _, ok := p.played[g][i]; !ok {
			return i
		}
	}
}

func (p *goldenPlayer) check(t *testing.T, f *v2.StreamEvidenceRecorded) {
	t.Helper()
	if f.GetPlayedThrough() > p.prefix(f.GetGeneration()) {
		t.Errorf("确认下界超过连续消费前缀，代次 %d", f.GetGeneration())
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for position := range p.played[f.GetGeneration()] {
		if f.PossiblyPlayedThrough != nil && position >= f.GetPossiblyPlayedThrough() {
			t.Errorf("实际消费位置 %d 超过上界 %d，代次 %d", position, f.GetPossiblyPlayedThrough(), f.GetGeneration())
		}
	}
	if p.stale != 0 {
		t.Errorf("封代或换代后仍消费旧代采样 %d 个", p.stale)
	}
}

func goldenReply(seed, round uint64, chunks int, done bool) ([]realtime.Event, []uint16) {
	id := fmt.Sprintf("reply-%d", round)
	text := realtime.Event{Kind: realtime.AssistantText, ResponseID: id, Text: fmt.Sprintf("Ahead%d 未经字音对齐的模型转写", round), Final: true}
	var result []realtime.Event
	if seed%2 != 0 {
		result = append(result, text)
	}
	rng := rand.New(rand.NewPCG(seed, round))
	var samples []uint16
	for range chunks {
		pcm := make([]byte, 4)
		for i := range 2 {
			x := uint16(rng.Uint32())
			binary.LittleEndian.PutUint16(pcm[2*i:], x)
			samples = append(samples, x)
		}
		result = append(result, realtime.Event{Kind: realtime.AssistantAudio, ResponseID: id, Audio: pcm})
	}
	if seed%2 == 0 {
		result = append(result, text)
	}
	if done {
		result = append(result, realtime.Event{Kind: realtime.ResponseDone, ResponseID: id})
	}
	return result, samples
}

// 代理将 ACK 交给测试调度，让测试能在两个方向保持明确的因果顺序。
// 未命中故障的消息保持原样，保留二进制 WS 入口和 SDK 的真实编解码。
type goldenWire struct {
	ctx      context.Context
	t        *testing.T
	srv      *httptest.Server
	acks     chan *v2.PlaybackAck
	controls chan *v2.CallControl
	down     chan *v2.GatewayMessage
	peers    chan [2]*websocket.Conn
	conn     [2]*websocket.Conn
}

func newGoldenWire(t *testing.T, ctx context.Context, url string, hold func(*v2.GatewayMessage) bool) *goldenWire {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	w := &goldenWire{ctx: ctx, t: t, acks: make(chan *v2.PlaybackAck, 64), controls: make(chan *v2.CallControl, 32),
		down: make(chan *v2.GatewayMessage, 128), peers: make(chan [2]*websocket.Conn, 1)}
	w.srv = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		terminal, err := websocket.Accept(rw, r, nil)
		if err != nil {
			return
		}
		defer terminal.CloseNow()
		gateway, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(url, "http")+"/v2/connect", nil)
		if err != nil {
			return
		}
		defer gateway.CloseNow()
		terminal.SetReadLimit(1 << 20)
		gateway.SetReadLimit(1 << 20)
		select {
		case w.peers <- [2]*websocket.Conn{gateway, terminal}:
		case <-ctx.Done():
			return
		}
		linked, stop := context.WithCancel(ctx)
		defer stop()
		var wg sync.WaitGroup
		wg.Go(func() {
			defer stop()
			for {
				kind, data, err := terminal.Read(linked)
				if err != nil {
					return
				}
				m := &v2.NodeMessage{}
				if err := proto.Unmarshal(data, m); err != nil || kind != websocket.MessageBinary {
					t.Error("上行不是合法二进制协议帧")
					return
				}
				if a := m.GetPlaybackAck(); a != nil {
					select {
					case w.acks <- a:
					case <-linked.Done():
						return
					}
					continue
				}
				if control := m.GetCallControl(); control.GetAction() == v2.CallAction_CALL_ACTION_INTERRUPT {
					select {
					case w.controls <- control:
					case <-linked.Done():
						return
					}
					continue
				}
				if gateway.Write(linked, kind, data) != nil {
					return
				}
			}
		})
		wg.Go(func() {
			defer stop()
			for {
				kind, data, err := gateway.Read(linked)
				if err != nil {
					return
				}
				m := &v2.GatewayMessage{}
				if err := proto.Unmarshal(data, m); err != nil || kind != websocket.MessageBinary {
					t.Error("下行不是合法二进制协议帧")
					return
				}
				if (hold == nil || !hold(m)) && terminal.Write(linked, kind, data) != nil {
					return
				}
				select {
				case w.down <- m:
				case <-linked.Done():
					return
				}
			}
		})
		wg.Wait()
	}))
	t.Cleanup(func() { cancel(); w.srv.Close() })
	return w
}

func (w *goldenWire) write(direction int, m proto.Message) {
	w.t.Helper()
	if w.conn[direction] == nil {
		w.conn = goldenPlaybackNext(w.t, w.ctx, w.peers)
	}
	data, err := proto.Marshal(m)
	goldenMust(w.t, err)
	goldenMust(w.t, w.conn[direction].Write(w.ctx, websocket.MessageBinary, data))
}

func (w *goldenWire) ack(a *v2.PlaybackAck) {
	w.write(0, &v2.NodeMessage{Msg: &v2.NodeMessage_PlaybackAck{PlaybackAck: a}})
}

func (w *goldenWire) interrupt(c *v2.CallControl) {
	w.write(0, &v2.NodeMessage{Msg: &v2.NodeMessage_CallControl{CallControl: c}})
}

func goldenWaitEvent(t *testing.T, ctx context.Context, media <-chan *v2.CallEvent, match func(*v2.CallEvent) bool) *v2.CallEvent {
	t.Helper()
	for {
		e := goldenPlaybackNext(t, ctx, media)
		if match(e) {
			return e
		}
	}
}

func goldenReport(t *testing.T, call *nodesdk.Call, player *goldenPlayer, g uint64) {
	t.Helper()
	if !call.ReportConsumed(g, player.prefix(g)) {
		t.Fatalf("SDK 拒绝代次 %d 的实际消费水位", g)
	}
}

func goldenScenario(t *testing.T, seed uint64) (context.Context, *goldenPlayer, chan *v2.CallEvent, chan *v2.StreamCancelled, nodesdk.CallHandler) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(stop)
	player := newGoldenPlayer()
	media := make(chan *v2.CallEvent, 64)
	cancels := make(chan *v2.StreamCancelled, 16)
	handler := nodesdk.CallHandler{
		RenderedSampleAck: true,
		OnEvent: func(_ *nodesdk.Call, e *v2.CallEvent) {
			player.enqueue(e)
			media <- e
		},
		OnCancelled: func(_ *nodesdk.Call, c *v2.StreamCancelled) {
			player.stop(c.GetGeneration())
			cancels <- c
		},
	}
	t.Logf("seed=%d", seed)
	return ctx, player, media, cancels, handler
}
