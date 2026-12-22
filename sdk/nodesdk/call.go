package nodesdk

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// CallHandler 的回调在接收 goroutine 中串行调用。播放器应尽快把控制信号交给消费和排程音频的线程。
type CallHandler struct {
	OnEvent func(*Call, *v1.CallEvent)
	// OnCancelled 也在本地 Interrupt 的调用线程上触发，播放器须串行处理排程与取消。
	OnCancelled func(*Call, *v1.StreamCancelled)
	// RenderedSampleAck 只有播放器能够上报真实消费水位时才开启。
	RenderedSampleAck bool
}

type callSend func(context.Context, *v1.NodeMessage) error

// Call 是一条连接上的语音通话。上行 PCM 为 16 位小端、单声道，采样率见 CallReady。
type Call struct {
	id      string
	handler CallHandler
	send    callSend
	offer   *v1.StreamFeatures
	ready   chan error

	// outMu 保持 ACK 快照与写入的顺序，挂断和打断写入也在同一把锁下。
	outMu            sync.Mutex
	mu               sync.Mutex
	interrupts       int
	pendingHangup    context.Context
	features         *v1.StreamFeatures
	streamID         string
	generation       uint64
	cancelledThrough uint64
	playbacks        map[uint64]*playback
	timer            *time.Timer
	ended            bool
}

func streamOffer(rendered bool) *v1.StreamFeatures {
	return &v1.StreamFeatures{Version: 1, ReceivedAck: true, RenderedSampleAck: rendered}
}

func intersectStreamFeatures(offer, accepted *v1.StreamFeatures) *v1.StreamFeatures {
	if offer.GetVersion() == 0 || accepted.GetVersion() == 0 {
		return nil
	}
	return &v1.StreamFeatures{
		Version: min(offer.GetVersion(), accepted.GetVersion()), ReceivedAck: offer.GetReceivedAck() && accepted.GetReceivedAck(),
		RenderedSampleAck: offer.GetRenderedSampleAck() && accepted.GetRenderedSampleAck(),
	}
}

// StartCall 开始一次通话，收到 CallReady 后返回。Call 不随连接重连。
func (c *Client) StartCall(ctx context.Context, sessionID string, handler CallHandler) (*Call, error) {
	s := &c.sessions
	for ctx.Err() == nil {
		s.mu.Lock()
		if s.send == nil {
			ready := s.ready
			s.mu.Unlock()
			select {
			case <-ready:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		call := &Call{
			id: "call_" + NewInputID()[3:], handler: handler, send: s.send, ready: make(chan error, 1),
			offer:     intersectStreamFeatures(streamOffer(handler.RenderedSampleAck && handler.OnCancelled != nil && handler.OnEvent != nil), s.features),
			playbacks: map[uint64]*playback{},
		}
		s.calls[call.id] = call
		s.mu.Unlock()
		start := &v1.CallStart{CallId: call.id, SessionId: sessionID, PlayerFeatures: call.offer}
		if err := call.send(ctx, &v1.NodeMessage{Msg: &v1.NodeMessage_CallStart{CallStart: start}}); err != nil {
			s.removeCall(call.id)
			return nil, err
		}
		select {
		case err := <-call.ready:
			if err != nil {
				return nil, err
			}
			return call, nil
		case <-ctx.Done():
			go func() { _ = call.Hangup(context.Background()) }()
			return nil, ctx.Err()
		}
	}
	return nil, ctx.Err()
}

func (c *Call) ID() string { return c.id }

func (c *Call) StreamID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.streamID
}

func (c *Call) SendAudio(ctx context.Context, pcm []byte) error {
	return c.write(ctx, &v1.NodeMessage{Msg: &v1.NodeMessage_CallAudio{CallAudio: &v1.CallAudio{CallId: c.id, Pcm: pcm}}})
}

func (c *Call) Mute(ctx context.Context, muted bool) error {
	action := v1.CallAction_CALL_ACTION_UNMUTE
	if muted {
		action = v1.CallAction_CALL_ACTION_MUTE
	}
	return c.control(ctx, action, nil)
}

// Interrupt 请求打断当前代次，先同步通知宿主停播，再发送带代次的控制帧。
func (c *Call) Interrupt(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.outMu.Lock()
	c.mu.Lock()
	if c.features == nil {
		c.mu.Unlock()
		defer c.outMu.Unlock()
		return c.control(ctx, v1.CallAction_CALL_ACTION_INTERRUPT, nil)
	}
	cancel := &v1.StreamCancelled{
		StreamId: c.streamID, Generation: c.generation, CancelId: NewInputID(), Reason: "interrupt",
	}
	if !c.beginCancel(cancel) {
		c.mu.Unlock()
		c.outMu.Unlock()
		return nil
	}
	p := c.playbacks[c.generation]
	p.controlPending = true
	c.interrupts++
	c.mu.Unlock()
	c.outMu.Unlock()

	if c.handler.OnCancelled != nil {
		c.handler.OnCancelled(c, cancel)
	}
	c.outMu.Lock()
	defer c.outMu.Unlock()
	err := c.control(ctx, v1.CallAction_CALL_ACTION_INTERRUPT, cancel)

	c.mu.Lock()
	p.controlPending = false
	c.interrupts--
	var hangup context.Context
	if c.interrupts == 0 {
		hangup, c.pendingHangup = c.pendingHangup, nil
	}
	terminal := p.dirty && p.settled
	if !c.ended && p.dirty && !terminal {
		c.queueAck(p)
	}
	c.mu.Unlock()

	if hangup != nil && hangup.Err() == nil {
		return errors.Join(err, c.hangup(hangup))
	}
	if terminal {
		_ = c.flushAcks(context.Background(), p)
	}
	return err
}

// Hangup 在挂断前冲刷待发的 ACK。若仍在执行本地停播回调，挂断排在打断控制之后。
func (c *Call) Hangup(ctx context.Context) error {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	if c.interrupts > 0 && !c.ended {
		if c.pendingHangup == nil || c.pendingHangup.Err() != nil {
			c.pendingHangup = ctx
		}
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()
	return c.hangup(ctx)
}

func (c *Call) hangup(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := c.flushAcks(ctx, nil)
	return errors.Join(err, c.control(ctx, v1.CallAction_CALL_ACTION_HANGUP, nil))
}

func (c *Call) control(ctx context.Context, action v1.CallAction, cancel *v1.StreamCancelled) error {
	return c.write(ctx, &v1.NodeMessage{Msg: &v1.NodeMessage_CallControl{CallControl: &v1.CallControl{
		CallId: c.id, Action: action, Generation: cancel.GetGeneration(), CancelId: cancel.GetCancelId(), StreamId: cancel.GetStreamId(),
	}}})
}

func (c *Call) write(ctx context.Context, msg *v1.NodeMessage) error {
	c.mu.Lock()
	ended := c.ended
	c.mu.Unlock()
	if ended {
		return ErrDisconnected
	}
	return c.send(ctx, msg)
}

func (c *Call) emit(e *v1.CallEvent) {
	if c.handler.OnEvent != nil {
		c.handler.OnEvent(c, e)
	}
}

func (c *Call) event(e *v1.CallEvent) {
	switch k := e.GetKind().(type) {
	case *v1.CallEvent_Ready:
		c.mu.Lock()
		if k.Ready.GetStreamId() != "" {
			c.features = intersectStreamFeatures(c.offer, k.Ready.GetEffectiveFeatures())
			if c.features != nil {
				c.streamID = k.Ready.GetStreamId()
			}
		}
		c.mu.Unlock()
		c.resolve(nil)
	case *v1.CallEvent_Error:
		err := &RequestError{Code: k.Error.GetCode(), Message: k.Error.GetMessage()}
		if k.Error.GetRetryAt() != nil {
			err.RetryAt = k.Error.GetRetryAt().AsTime()
		}
		c.end(err)
	case *v1.CallEvent_Ended:
		c.end(fmt.Errorf("call ended: %s", k.Ended.GetReason()))
	case *v1.CallEvent_Audio, *v1.CallEvent_Text, *v1.CallEvent_ResponseDone:
		chunks, p, emit := c.media(e)
		for _, chunk := range chunks {
			if !c.deliverable(p) {
				return
			}
			c.emit(&v1.CallEvent{CallId: c.id, Kind: &v1.CallEvent_Audio{Audio: chunk}})
		}
		if !emit || (p != nil && !c.deliverable(p)) {
			return
		}
	}
	c.emit(e)
}

func (c *Call) deliverable(p *playback) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.ended && p.cancel == nil
}

func (c *Call) media(e *v1.CallEvent) ([]*v1.CallOutputAudio, *playback, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.features == nil {
		return nil, nil, true
	}
	switch k := e.GetKind().(type) {
	case *v1.CallEvent_Audio:
		p := c.accept(k.Audio.GetGeneration())
		if p != nil {
			chunks, ok := p.accept(k.Audio)
			if ok {
				c.queueAck(p)
			}
			return chunks, p, false
		}
	case *v1.CallEvent_Text:
		g := k.Text.GetGeneration()
		if k.Text.GetRole() == "user" && g == 0 {
			return nil, nil, true
		}
		p := c.accept(g)
		if p != nil && k.Text.GetChunkSeq() > p.textChunk {
			p.textChunk = k.Text.GetChunkSeq()
			return nil, p, true
		}
	case *v1.CallEvent_ResponseDone:
		p := c.accept(k.ResponseDone.GetGeneration())
		if p != nil && p.done == nil {
			chunks := p.finish(k.ResponseDone)
			c.queueAck(p)
			return chunks, p, true
		}
	}
	return nil, nil, false
}

func (c *Call) accept(g uint64) *playback {
	if g <= c.cancelledThrough || g < c.generation {
		return nil
	}
	if g > c.generation {
		if old := c.playbacks[c.generation]; old != nil {
			old.releasePending()
		}
		c.generation = g
		c.forgetSettled()
	}
	return c.playback(g)
}

func (c *Call) playback(g uint64) *playback {
	p := c.playbacks[g]
	if p == nil {
		p = &playback{generation: g, nextChunk: 1, continuous: true, pending: map[uint64]*v1.CallOutputAudio{}}
		c.playbacks[g] = p
	}
	return p
}

func (c *Call) cancelled(cancel *v1.StreamCancelled) {
	c.mu.Lock()
	ok := c.beginCancel(cancel)
	c.mu.Unlock()
	if ok && c.handler.OnCancelled != nil {
		c.handler.OnCancelled(c, cancel)
	}
}

func (c *Call) beginCancel(cancel *v1.StreamCancelled) bool {
	g := cancel.GetGeneration()
	if c.ended || c.features == nil || g == 0 || cancel.GetStreamId() != c.streamID {
		return false
	}
	p := c.playbacks[g]
	if p != nil && (p.cancel != nil || (p.settled && g <= c.cancelledThrough)) {
		return false
	}
	if p == nil && (g <= c.cancelledThrough || (g < c.generation && !c.hasUnsettledBefore(g))) {
		return false
	}
	c.cancelledThrough = max(c.cancelledThrough, g)
	// 已排空的目标仍可能有更早的音频在宿主队列中，通知停播但保留既有终态证据。
	if (p != nil && p.settled) || (p == nil && g < c.generation) {
		return true
	}
	p = c.playback(g)
	p.cancel, p.cancelAt = cancel, time.Now()
	p.releasePending()
	return true
}

func (c *Call) hasUnsettledBefore(generation uint64) bool {
	for g, p := range c.playbacks {
		if g < generation && !p.settled {
			return true
		}
	}
	return false
}

// ReportConsumed 上报连续实际消费前缀的源采样水位，可显式上报 0。
func (c *Call) ReportConsumed(generation, through uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.playbacks[generation]
	if c.ended || !c.features.GetRenderedSampleAck() || p == nil || p.settled || through > p.received ||
		(p.played != nil && through < *p.played) {
		return false
	}
	if p.played == nil || through != *p.played {
		p.played = proto.Uint64(through)
		c.queueAck(p)
	}
	return true
}

// PlaybackDrained 确认生成已结束的代次已排空，且以后不会再消费。
func (c *Call) PlaybackDrained(generation uint64) bool {
	return c.settle(generation, false)
}

// PlaybackStopped 确认收到取消的代次已停播清队。先用 ReportConsumed 提交最终消费水位。
func (c *Call) PlaybackStopped(generation uint64) bool {
	return c.settle(generation, true)
}

func (c *Call) settle(generation uint64, stopped bool) bool {
	c.mu.Lock()
	p := c.playbacks[generation]
	if c.ended || p == nil || p.settled || stopped != (p.cancel != nil) || (!stopped && p.done == nil) {
		c.mu.Unlock()
		return false
	}
	if stopped {
		p.stopElapsed = proto.Uint64(uint64(time.Since(p.cancelAt).Microseconds()))
	}
	p.settled = true
	p.dirty = c.ackEnabled()
	immediate := p.dirty && !p.controlPending
	c.forgetSettled()
	c.mu.Unlock()

	if immediate {
		c.outMu.Lock()
		defer c.outMu.Unlock()
		_ = c.flushAcks(context.Background(), p)
	}
	return true
}

func (c *Call) ackEnabled() bool {
	return c.features.GetReceivedAck() || c.features.GetRenderedSampleAck()
}

func (c *Call) queueAck(p *playback) {
	if !c.ackEnabled() {
		return
	}
	p.dirty = true
	if c.timer == nil {
		c.timer = time.AfterFunc(playbackAckInterval, c.flushTimedAcks)
	}
}

func (c *Call) flushTimedAcks() {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	c.mu.Lock()
	c.timer = nil
	c.mu.Unlock()
	_ = c.flushAcks(context.Background(), nil)
}

// flushAcks 在 outMu 保护下写回报，状态锁只用于取快照。
func (c *Call) flushAcks(ctx context.Context, only *playback) error {
	c.mu.Lock()
	var acks []*v1.PlaybackAck
	for _, p := range c.playbacks {
		if (only == nil || only == p) && p.dirty && !p.controlPending {
			p.dirty = false
			acks = append(acks, p.ack(c.streamID, c.features.GetReceivedAck()))
		}
	}
	c.forgetSettled()
	c.mu.Unlock()
	for _, ack := range acks {
		if err := c.write(ctx, &v1.NodeMessage{Msg: &v1.NodeMessage_PlaybackAck{PlaybackAck: ack}}); err != nil {
			return err
		}
	}
	return nil
}

func (c *Call) forgetSettled() {
	for g, p := range c.playbacks {
		if p.settled && !p.dirty && g < c.generation {
			delete(c.playbacks, g)
		}
	}
}

func (c *Call) resolve(err error) {
	select {
	case c.ready <- err:
	default:
	}
}

func (c *Call) end(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ended = true
	c.pendingHangup = nil
	if c.timer != nil {
		c.timer.Stop()
	}
	clear(c.playbacks)
	c.resolve(err)
}

// CallByID 返回本连接上的 Call，由原生绑定按通话 ID 路由控制和播放器回报。
func (c *Client) CallByID(id string) *Call {
	return c.sessions.call(id)
}
