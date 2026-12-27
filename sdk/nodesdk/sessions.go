package nodesdk

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// 会话客户端与 Node 共用同一条连接，
// 订阅 Session 的事件流并提交输入、审批等。断线重连后订阅自动按最后收到的 seq 续传。

// SessionHandler receives messages for a session subscription.
// Callbacks are invoked serially in arrival order on the receive goroutine and must not block.
type SessionHandler interface {
	OnEvent(e *v2.Event)
	// OnDelta receives live model output deltas: replace the current draft when Snapshot is true, and discard uncommitted drafts on End.
	OnDelta(d *v2.LiveDelta)
	// OnEnded is called when the gateway closes the subscription (see v2.SubscriptionEnded for reasons); no further callbacks follow.
	OnEnded(reason string)
}

// PresenceHandler is an optional SessionHandler extension receiving full lists of present devices on subscribe and on each change.
type PresenceHandler interface {
	OnPresence(p *v2.Presence)
}

// StreamCancellationHandler is an optional SessionHandler extension for stream cancellation signals.
// The signal carries only a stream ID; hosts match drafts by exec_id.
type StreamCancellationHandler interface {
	OnStreamCancelled(cancel *v2.StreamCancelled)
}

// ErrDisconnected indicates the connection was lost after sending a request and before receiving a response; the outcome is unknown.
// Create requests with an idempotency key and SubmitInput calls with an input ID are retried automatically.
var ErrDisconnected = errors.New("nodesdk: connection lost before response; outcome unknown")

// RequestError describes a request rejected by the gateway (see v2.ClientError for Code values).
type RequestError struct {
	Code    string
	Message string
	// RetryAt is the quota reset time when Code is "quota_exceeded".
	RetryAt time.Time
}

func (e *RequestError) Error() string { return e.Code + ": " + e.Message }

type subscriber struct {
	// after 是这个订阅者已收到的最后一个 seq：重新订阅与旧订阅的残留消息可能重叠，只交给它更新的事件。
	after   uint64
	h       SessionHandler
	streams liveGenerations
}

// subscription 是一个 Session 在本连接上的订阅。Subscribe 的订阅者至多一个（新的取代旧的）；PendingTracker 对子 Session
// 的订阅者（observe）与它并存、各自取消，这样 HostApp 打开子 Session 时不会挤掉跟踪器的订阅，反之亦然。网关上一个 Session
// 只有一个订阅（重复订阅以新的 after_seq 重新开始），从各订阅者中最小的 after 续传，每个订阅者各自丢弃已收到的事件。
type subscription struct {
	primary   *subscriber
	observers []*subscriber
	// focused 是 Subscribe 的订阅者最近一次 SetActivity 报告的前台状态，重连后随订阅重发（"正在输入"是瞬时的，不重发）。
	focused bool
}

func (sub *subscription) members() []*subscriber {
	if sub == nil {
		return nil
	}
	out := make([]*subscriber, 0, 1+len(sub.observers))
	if sub.primary != nil {
		out = append(out, sub.primary)
	}
	return append(out, sub.observers...)
}

func (sub *subscription) has(n *subscriber) bool {
	return sub != nil && (sub.primary == n || slices.Contains(sub.observers, n))
}

func (sub *subscription) minAfter() uint64 {
	var after uint64
	for i, n := range sub.members() {
		if i == 0 || n.after < after {
			after = n.after
		}
	}
	return after
}

type sessions struct {
	mu sync.Mutex
	// send 为 nil 表示当前未连接；ready 在连接建立时关闭，断开时换新。
	send     func(context.Context, *v2.NodeMessage) error
	ready    chan struct{}
	subs     map[string]*subscription
	pending  map[string]chan *v2.ClientResponse
	nextID   uint64
	features *v2.StreamFeatures
	calls    map[string]*Call
}

func (s *sessions) init() {
	s.ready = make(chan struct{})
	s.subs = map[string]*subscription{}
	s.pending = map[string]chan *v2.ClientResponse{}
	s.calls = map[string]*Call{}
}

// attach 在连接建立后调用：重新订阅全部 Session，并放行等待连接的请求。
func (s *sessions) attach(send callSend, features *v2.StreamFeatures) error {
	ctx := context.Background()
	s.mu.Lock()
	defer s.mu.Unlock()
	for sid, sub := range s.subs {
		if err := send(ctx, subscribeMsg(sid, sub.minAfter())); err != nil {
			return err
		}
		if sub.focused {
			if err := send(ctx, activityMsg(sid, true, false)); err != nil {
				return err
			}
		}
	}
	s.send = send
	s.features = features
	close(s.ready)
	return nil
}

// detach 在连接断开时调用：未收到响应的请求以 ErrDisconnected 结束。
func (s *sessions) detach() {
	s.mu.Lock()
	s.send, s.features = nil, nil
	s.ready = make(chan struct{})
	calls := s.calls
	s.calls = map[string]*Call{}
	for id, ch := range s.pending {
		close(ch)
		delete(s.pending, id)
	}
	s.mu.Unlock()
	for _, call := range calls {
		call.event(&v2.CallEvent{CallId: call.id, Kind: &v2.CallEvent_Ended{Ended: &v2.CallEnded{Reason: "disconnected"}}})
	}
}

func (s *sessions) removeCall(id string) {
	s.mu.Lock()
	delete(s.calls, id)
	s.mu.Unlock()
}

func (s *sessions) call(id string) *Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[id]
}

func (s *sessions) handleStreamCancelled(cancel *v2.StreamCancelled) {
	if cancel.GetStreamId() == "" || cancel.GetGeneration() == 0 {
		return
	}
	s.mu.Lock()
	if s.features == nil {
		s.mu.Unlock()
		return
	}
	var calls []*Call
	var subs map[string][]*subscriber
	for _, call := range s.calls {
		calls = append(calls, call)
	}
	subs = make(map[string][]*subscriber, len(s.subs))
	for sid, sub := range s.subs {
		subs[sid] = sub.members()
	}
	s.mu.Unlock()
	for _, call := range calls {
		if call.StreamID() == cancel.GetStreamId() {
			call.cancelled(cancel)
			return
		}
	}
	for sid, members := range subs {
		for _, n := range members {
			if s.current(sid, n) && n.streams.cancel(cancel) {
				if h, ok := n.h.(StreamCancellationHandler); ok {
					h.OnStreamCancelled(cancel)
				}
			}
		}
	}
}

func activityMsg(sid string, focused, typing bool) *v2.NodeMessage {
	return &v2.NodeMessage{Msg: &v2.NodeMessage_Activity{Activity: &v2.Activity{SessionId: sid, Focused: focused, Typing: typing}}}
}

func subscribeMsg(sid string, after uint64) *v2.NodeMessage {
	return &v2.NodeMessage{Msg: &v2.NodeMessage_Subscribe{Subscribe: &v2.Subscribe{SessionId: sid, AfterSeq: after}}}
}

// handle 处理会话客户端消息；其他消息返回 false。
func (s *sessions) handle(m *v2.GatewayMessage) bool {
	switch m := m.GetMsg().(type) {
	case *v2.GatewayMessage_Event:
		sid, seq := m.Event.GetSessionId(), m.Event.GetSeq()
		s.mu.Lock()
		streams := s.features != nil
		// 重新订阅与旧订阅的残留消息可能重叠：每个订阅者只接受比自己已收到的更新的事件。
		var fresh []*subscriber
		for _, n := range s.subs[sid].members() {
			if seq > n.after {
				n.after = seq
				fresh = append(fresh, n)
			}
		}
		s.mu.Unlock()
		for _, n := range fresh {
			if s.current(sid, n) {
				if streams {
					n.streams.event(m.Event)
				}
				n.h.OnEvent(m.Event)
			}
		}
	case *v2.GatewayMessage_Delta:
		sid := m.Delta.GetSessionId()
		s.mu.Lock()
		streams, receivers := s.features != nil, s.subs[sid].members()
		s.mu.Unlock()
		for _, n := range receivers {
			if s.current(sid, n) && (!streams || n.streams.delta(m.Delta)) {
				n.h.OnDelta(m.Delta)
			}
		}
	case *v2.GatewayMessage_StreamCancelled:
		s.handleStreamCancelled(m.StreamCancelled)
	case *v2.GatewayMessage_CallEvent:
		e := m.CallEvent
		if call := s.call(e.GetCallId()); call != nil {
			if e.GetEnded() != nil || e.GetError() != nil {
				s.removeCall(call.id)
			}
			call.event(e)
		}
	case *v2.GatewayMessage_Presence:
		sid := m.Presence.GetSessionId()
		for _, n := range s.members(sid) {
			if ph, ok := n.h.(PresenceHandler); ok && s.current(sid, n) {
				ph.OnPresence(m.Presence)
			}
		}
	case *v2.GatewayMessage_SubscriptionEnded:
		sid := m.SubscriptionEnded.GetSessionId()
		s.mu.Lock()
		ended := s.subs[sid].members()
		delete(s.subs, sid)
		s.mu.Unlock()
		for _, n := range ended {
			n.h.OnEnded(m.SubscriptionEnded.GetReason())
		}
	case *v2.GatewayMessage_Response:
		s.mu.Lock()
		ch := s.pending[m.Response.GetRequestId()]
		delete(s.pending, m.Response.GetRequestId())
		s.mu.Unlock()
		if ch != nil {
			ch <- m.Response
		}
	default:
		return false
	}
	return true
}

func (s *sessions) members(sid string) []*subscriber {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subs[sid].members()
}

// current 报告订阅者是否仍在订阅：前一个回调可能取消了同一 Session 的其他订阅者，已取消的不再回调。
func (s *sessions) current(sid string, n *subscriber) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subs[sid].has(n)
}

// Subscribe subscribes to events with seq greater than after and subsequent live deltas for sessionID, returning a cancel function.
// If disconnected, it subscribes automatically once connected; re-subscribing to the same session replaces the previous subscription.
func (c *Client) Subscribe(sessionID string, after uint64, h SessionHandler) (cancel func()) {
	return c.sessions.add(sessionID, &subscriber{after: after, h: h}, true)
}

// observe 是 PendingTracker 对子 Session 的订阅：与 Subscribe 的订阅者并存，互不取代，各自取消。
func (c *Client) observe(sessionID string, after uint64, h SessionHandler) (cancel func()) {
	return c.sessions.add(sessionID, &subscriber{after: after, h: h}, false)
}

func (s *sessions) add(sid string, n *subscriber, primary bool) (cancel func()) {
	s.mu.Lock()
	sub := s.subs[sid]
	if sub == nil {
		sub = &subscription{}
		s.subs[sid] = sub
	}
	if primary {
		sub.primary = n
	} else {
		sub.observers = append(sub.observers, n)
	}
	// 新的订阅者可能需要比已收到的更早的事件：网关上重新订阅，从最小的 after 续传；其他订阅者丢弃重放的事件。
	if s.send != nil {
		_ = s.send(context.Background(), subscribeMsg(sid, sub.minAfter()))
	}
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		sub := s.subs[sid]
		switch {
		case sub == nil:
			return
		case primary:
			if sub.primary != n {
				return
			}
			sub.primary = nil
		default:
			i := slices.Index(sub.observers, n)
			if i < 0 {
				return
			}
			sub.observers = slices.Delete(sub.observers, i, i+1)
		}
		s.release(sid, sub)
	}
}

// release 在一个订阅者取消后调用（持有 mu）：没有订阅者时退订；Subscribe 的订阅者走了而跟踪器还在时撤下前台状态，
// 否则网关以为用户仍在看这个 Session，不再推送它的提醒。
func (s *sessions) release(sid string, sub *subscription) {
	if sub.primary == nil && len(sub.observers) == 0 {
		delete(s.subs, sid)
		if s.send != nil {
			_ = s.send(context.Background(), &v2.NodeMessage{Msg: &v2.NodeMessage_Unsubscribe{Unsubscribe: &v2.Unsubscribe{SessionId: sid}}})
		}
		return
	}
	if sub.primary == nil && sub.focused {
		sub.focused = false
		if s.send != nil {
			_ = s.send(context.Background(), activityMsg(sid, false, false))
		}
	}
}

// SetActivity reports this device's state in a subscribed session: focused means the session is in the foreground,
// and typing means active input (expires after 10s on the gateway unless refreshed). Unsubscribed sessions are ignored.
// When disconnected, only focused is retained and re-sent on reconnect.
func (c *Client) SetActivity(sessionID string, focused, typing bool) {
	s := &c.sessions
	s.mu.Lock()
	defer s.mu.Unlock()
	sub := s.subs[sessionID]
	if sub == nil || sub.primary == nil {
		return
	}
	sub.focused = focused
	if s.send != nil {
		_ = s.send(context.Background(), activityMsg(sessionID, focused, typing))
	}
}

// Request sends a client request and waits for a response, waiting for connection if disconnected. request_id is populated by the SDK.
// Returns immediately when ctx is canceled, including during a stalled write (which closes and reconnects).
// CreateSession requests with an idempotency key are retried automatically with the same key after disconnects.
func (c *Client) Request(ctx context.Context, req *v2.ClientRequest) (*v2.ClientResponse, error) {
	return c.requestWithRetry(ctx, req, req.GetCreateSession().GetIdempotencyKey() != "")
}

func (c *Client) requestWithRetry(ctx context.Context, req *v2.ClientRequest, idempotent bool) (*v2.ClientResponse, error) {
	for {
		resp, err := c.request(ctx, req)
		if errors.Is(err, ErrDisconnected) && idempotent {
			continue // request 会等到重新连接
		}
		return resp, err
	}
}

func (c *Client) request(ctx context.Context, req *v2.ClientRequest) (*v2.ClientResponse, error) {
	s := &c.sessions
	var ch chan *v2.ClientResponse
	for ch == nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		if s.send == nil {
			ready := s.ready
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ready:
			}
			continue
		}
		s.nextID++
		req.RequestId = "r" + strconv.FormatUint(s.nextID, 10)
		ch = make(chan *v2.ClientResponse, 1)
		s.pending[req.RequestId] = ch
		send := s.send
		s.mu.Unlock()
		// 在锁外写：写入可能阻塞，持锁会挡住响应的分发、订阅变更与断线清理。
		if err := send(ctx, &v2.NodeMessage{Msg: &v2.NodeMessage_Request{Request: req}}); err != nil {
			s.mu.Lock()
			delete(s.pending, req.RequestId)
			s.mu.Unlock()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// 写入失败时连接已断开，请求可能已经到达：与断开在响应之前相同，结果未知。
			return nil, fmt.Errorf("%w: %v", ErrDisconnected, err)
		}
	}
	select {
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.pending, req.GetRequestId())
		s.mu.Unlock()
		return nil, ctx.Err()
	case resp, ok := <-ch:
		if !ok {
			return nil, ErrDisconnected
		}
		if e := resp.GetError(); e != nil {
			re := &RequestError{Code: e.GetCode(), Message: e.GetMessage()}
			if e.GetRetryAt() != nil {
				re.RetryAt = e.GetRetryAt().AsTime()
			}
			return nil, re
		}
		return resp, nil
	}
}

// CreateSession creates a session for the connected end user with a fresh idempotency key retried across disconnects.
// An empty version defers to deployment routing configuration.
func (c *Client) CreateSession(ctx context.Context, agent, version string) (string, error) {
	return c.CreateSessionWithKey(ctx, agent, version, NewInputID())
}

// CreateSessionWithKey creates a session using the specified idempotency key. Persist the key to retry across process restarts.
// An empty key disables deduplication and leaves disconnect recovery to the caller.
func (c *Client) CreateSessionWithKey(ctx context.Context, agent, version, key string) (string, error) {
	resp, err := c.Request(ctx, &v2.ClientRequest{Op: &v2.ClientRequest_CreateSession{CreateSession: &v2.CreateSession{
		TargetId: agent, TargetVersion: version, IdempotencyKey: key}}})
	if err != nil {
		return "", err
	}
	return resp.GetSessionId(), nil
}

// Submit submits input: steers an active run (steered is true) or starts a new run otherwise.
//
// Generates an input ID per call and retries automatically with the same ID after disconnects until a response arrives or ctx ends.
// The gateway deduplicates normal inputs with an input ID via its durable acceptance log.
func (c *Client) Submit(ctx context.Context, sessionID string, input ...*v2.ContentBlock) (runID string, steered bool, err error) {
	resp, err := c.SubmitInput(ctx, &v2.SubmitInput{SessionId: sessionID, Input: input, InputId: NewInputID()})
	if err != nil {
		return "", false, err
	}
	return resp.GetExecId(), resp.GetSteered(), nil
}

// SubmitInput submits input and returns the full response (answered, duplicate, etc.). An empty InputId disables deduplication and retries;
// persist a caller-generated ID to retry across process restarts.
func (c *Client) SubmitInput(ctx context.Context, in *v2.SubmitInput) (*v2.ClientResponse, error) {
	return c.requestWithRetry(ctx, &v2.ClientRequest{Op: &v2.ClientRequest_Submit{Submit: in}}, in.GetInputId() != "")
}

// NewInputID generates a random input ID.
func NewInputID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return "in_" + hex.EncodeToString(b[:])
}

// UIContext builds a UI context ContentBlock to accompany user input in Submit so models can resolve deictic references.
// Each field is length-bounded; oversized values are rejected as invalid.
func UIContext(screen, ref, selection, content string) *v2.ContentBlock {
	return &v2.ContentBlock{Kind: &v2.ContentBlock_UiContext{UiContext: &v2.UIContext{
		Screen: screen, Ref: ref, Selection: selection, Content: content}}}
}

// SubmitText submits a text input block to the given session.
func (c *Client) SubmitText(ctx context.Context, sessionID, text string) (execID string, steered bool, err error) {
	return c.Submit(ctx, sessionID, &v2.ContentBlock{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: text}}})
}

// Interrupt cancels the specified active execution.
func (c *Client) Interrupt(ctx context.Context, sessionID, execID string) error {
	_, err := c.Request(ctx, &v2.ClientRequest{Op: &v2.ClientRequest_Interrupt{Interrupt: &v2.InterruptExecution{
		SessionId: sessionID, ExecId: execID}}})
	return err
}

// Decide approves or denies a pending high-risk effect.
func (c *Client) Decide(ctx context.Context, sessionID, effectID string, approve bool) error {
	_, err := c.Request(ctx, &v2.ClientRequest{Op: &v2.ClientRequest_Decide{Decide: &v2.DecideApproval{
		SessionId: sessionID, EffectId: effectID, Approve: approve}}})
	return err
}

// RespondInteraction submits a JSON payload responding to an open generic interaction.
func (c *Client) RespondInteraction(ctx context.Context, sessionID, interactionID, responseID string, payloadJSON []byte) error {
	_, err := c.Request(ctx, &v2.ClientRequest{Op: &v2.ClientRequest_RespondInteraction{RespondInteraction: &v2.RespondInteraction{
		SessionId: sessionID, InteractionId: interactionID, ResponseId: responseID, PayloadJson: payloadJSON}}})
	return err
}

// CancelEffect requests cancellation of a pending or dispatched effect.
func (c *Client) CancelEffect(ctx context.Context, sessionID, effectID string) error {
	_, err := c.Request(ctx, &v2.ClientRequest{Op: &v2.ClientRequest_CancelEffect{CancelEffect: &v2.CancelEffect{
		SessionId: sessionID, EffectId: effectID}}})
	return err
}

// CloseSession closes the session permanently.
func (c *Client) CloseSession(ctx context.Context, sessionID, reason string) error {
	_, err := c.Request(ctx, &v2.ClientRequest{Op: &v2.ClientRequest_Close{Close: &v2.CloseSession{
		SessionId: sessionID, Reason: reason}}})
	return err
}
