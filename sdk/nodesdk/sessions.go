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

// 会话客户端与 Node 共用同一条连接（ADR-0024），
// 订阅 Session 的事件流并提交输入、审批等。断线重连后订阅自动按最后收到的 seq 续传。

// SessionHandler 接收一个订阅的消息。回调在连接的接收 goroutine 中按到达顺序串行调用，不应阻塞。
type SessionHandler interface {
	OnEvent(e *v2.Event)
	// OnDelta 收到模型输出的实时增量：Snapshot 为 true 时替换当前草稿，End 时丢弃未提交的草稿。
	OnDelta(d *v2.LiveDelta)
	// OnEnded 在网关结束订阅时调用（原因见 v2.SubscriptionEnded），之后不再回调。
	OnEnded(reason string)
}

// PresenceHandler 是 SessionHandler 的可选接口：接收在场设备列表（订阅后先收到一次，之后每次变化时收到全量）。
type PresenceHandler interface {
	OnPresence(p *v2.Presence)
}

// StreamCancellationHandler 是 SessionHandler 的可选接口。信号只有流 ID，宿主按 run_id 匹配草稿。
type StreamCancellationHandler interface {
	OnStreamCancelled(cancel *v2.StreamCancelled)
}

// ErrDisconnected 表示请求已发出，但连接在收到响应之前断开：结果未知。
// 带幂等键的创建由 Request 自动重试，带输入 ID 的提交由 SubmitInput 自动重试。
var ErrDisconnected = errors.New("nodesdk: connection lost before response; outcome unknown")

// RequestError 是网关拒绝请求的原因，Code 见 v2.ClientError。
type RequestError struct {
	Code    string
	Message string
	// RetryAt 在 Code 为 "quota_exceeded" 时是配额重置时间。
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

// Subscribe 订阅 Session 中 seq 大于 after 的事件与之后的实时增量，返回取消函数。
// 未连接时在连接建立后自动订阅；同一 Session 重复订阅时以新的为准。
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

// SetActivity 报告本设备在一个已订阅 Session 中的状态：focused 表示该 Session 正显示在前台，
// typing 表示正在输入（网关 10 秒后视为停止，持续输入时每隔几秒重发）。未订阅的 Session 忽略。
// 未连接时只记录前台状态，重连后随订阅重发。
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

// Request 发出一个客户端请求并等待响应；未连接时等待连接建立。request_id 由 SDK 填写。
// ctx 结束时立即返回，包括写入卡住时（此时连接随之关闭、重连）；ctx 已结束的请求不发出。
// 带幂等键的创建在断线后自动以同一键重试。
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

// CreateSession 为连接的 EndUser 创建 Session，每次调用生成一个幂等键，断线后以同一键重试。
// version 为空时按发布配置分流。
func (c *Client) CreateSession(ctx context.Context, agent, version string) (string, error) {
	return c.CreateSessionWithKey(ctx, agent, version, NewInputID())
}

// CreateSessionWithKey 以给定的幂等键创建 Session。需要跨进程重启继续重试的 HostApp 应持久保存键。
// key 为空时创建不去重，断线后由调用方处理。
func (c *Client) CreateSessionWithKey(ctx context.Context, agent, version, key string) (string, error) {
	resp, err := c.Request(ctx, &v2.ClientRequest{Op: &v2.ClientRequest_CreateSession{CreateSession: &v2.CreateSession{
		TargetId: agent, TargetVersion: version, IdempotencyKey: key}}})
	if err != nil {
		return "", err
	}
	return resp.GetSessionId(), nil
}

// Submit 提交输入：有活跃 Run 时作为插话（steered 为 true），否则开启新 Run。
//
// SDK 为每次提交生成输入 ID：连接在响应之前断开时，重连后以同一 ID 自动重试，直到得到结果或 ctx 结束。
// 网关按持久接受记录去重带 ID 的普通输入。
func (c *Client) Submit(ctx context.Context, sessionID string, input ...*v2.ContentBlock) (runID string, steered bool, err error) {
	resp, err := c.SubmitInput(ctx, &v2.SubmitInput{SessionId: sessionID, Input: input, InputId: NewInputID()})
	if err != nil {
		return "", false, err
	}
	return resp.GetExecId(), resp.GetSteered(), nil
}

// SubmitInput 提交输入并返回完整的响应（answered、duplicate 等）。in.InputId 为空时不去重、断线不重试；
// 需要在进程重启后继续重试的 HostApp 应自己生成并持久保存 ID。
func (c *Client) SubmitInput(ctx context.Context, in *v2.SubmitInput) (*v2.ClientResponse, error) {
	return c.requestWithRetry(ctx, &v2.ClientRequest{Op: &v2.ClientRequest_Submit{Submit: in}}, in.GetInputId() != "")
}

// NewInputID 生成一个随机的输入 ID。
func NewInputID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return "in_" + hex.EncodeToString(b[:])
}

// UIContext 返回界面上下文内容块，与用户的话一并提交（Submit），帮助模型理解"这个""这里"指什么
// （ADR-0024）。各字段有长度上限，超出时提交被拒绝（invalid）。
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
