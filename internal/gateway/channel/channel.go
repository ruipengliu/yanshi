// Package channel 是 Connection 的会话客户端角色：
// 在同一条连接上订阅多个 Session 的事件流，并执行客户端请求（创建 Session、输入、中断、审批、取消效果、响应交互、关闭）。
// 它与传输无关：wsgateway 负责收发帧，测试可以直接驱动 Conn。
package channel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// MaxSubscriptions 限制一条连接同时订阅的 Session 数。
const MaxSubscriptions = 32

// maxInflight 限制一条连接同时执行的请求数：避免慢操作阻塞同一连接上的设备结果。
const maxInflight = 8

// touchEvery 限制更新推送设备最近使用时间的频率：选择设备只需要分钟级的精度。
const touchEvery = time.Minute

// Identity 是连接认证得到的 EndUser 与设备；会话客户端只能访问该 EndUser 在该业务线下的 Session。
type Identity struct {
	BusinessLine string
	EndUser      string
	// 设备信息来自 Hello，用于在场显示。
	DeviceID string
	Label    string
	Kind     string
	// 握手协商的流能力，连接期间只读；nil 表示旧协议。
	StreamFeatures *v2.StreamFeatures
}

type Calls interface {
	Start(context.Context, call.StartRequest, func(*v2.CallEvent) error) (*call.Call, error)
}

type Handler struct {
	Service *service.Service
	Live    live.Bus
	// Presence 为 nil 时不记录、不推送在场。
	Presence *presence.Service
	// Push 非 nil 时，设备在前台使用（聚焦 Session、提交输入、审批、中断）时更新其最近使用时间。
	Push notify.Registry
	// Calls 为 nil 时不支持 Call。
	Calls Calls
	// Feeds 非 nil 时，本进程同一 Session 的事件流共用一个读者（feed.Hub）。
	Feeds *feed.Hub
	Clock clock.Clock
	// IDs 生成连接 ID，默认随机。
	IDs          ids.Generator
	Logger       *slog.Logger
	ClientAccess *auth.ClientAccess
	// AllowRequest 非 nil 时在处理客户端请求（NodeMessage_Request）前执行限流检查。
	AllowRequest func(businessLine, endUser string) bool
}

var errForbidden = errors.New("forbidden")

func clientPrincipal(id Identity) auth.Principal {
	return auth.Principal{BusinessLine: id.BusinessLine, EndUser: id.EndUser}
}

func (h *Handler) log() *slog.Logger {
	if h.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return h.Logger
}

func (h *Handler) now() time.Time {
	if h.Clock == nil {
		return time.Now()
	}
	return h.Clock.Now()
}

// Conn 是一条连接上的会话客户端状态。send 可被多个 goroutine 并发调用，须自行串行化。
type Conn struct {
	h      *Handler
	id     Identity
	connID string
	send   func(*v2.GatewayMessage) error

	ctx      context.Context
	cancel   context.CancelFunc
	inflight chan struct{}
	wg       sync.WaitGroup

	mu      sync.Mutex
	subs    map[string]*subscription
	touched time.Time
	running map[string]bool
	call    *callSlot
}

type callSlot struct {
	id     string
	c      *call.Call
	cancel context.CancelFunc
	hungUp bool
}

type subscription struct {
	after       uint64
	cancel      context.CancelFunc
	joined      bool
	focused     bool
	typingUntil time.Time
}

// Open 为一条已认证的连接创建会话客户端状态；连接结束时调用 Close。
func (h *Handler) Open(ctx context.Context, id Identity, send func(*v2.GatewayMessage) error) *Conn {
	ctx, cancel := context.WithCancel(ctx)
	gen := h.IDs
	if gen == nil {
		gen = ids.Random()
	}
	c := &Conn{
		h: h, id: id, connID: "conn_" + gen(), send: send, ctx: ctx, cancel: cancel,
		inflight: make(chan struct{}, maxInflight), subs: map[string]*subscription{}, running: map[string]bool{},
	}
	if h.Presence != nil {
		c.wg.Go(c.heartbeat)
	}
	return c
}

func (c *Conn) touch() {
	if c.h.Push == nil {
		return
	}
	now := c.h.now()
	c.mu.Lock()
	if now.Sub(c.touched) < touchEvery {
		c.mu.Unlock()
		return
	}
	c.touched = now
	c.mu.Unlock()
	if err := c.h.Push.Touch(c.ctx, c.id.BusinessLine, c.id.EndUser, c.id.DeviceID, now); err != nil && c.ctx.Err() == nil {
		c.h.log().Warn("push device touch failed", "err_code", tracing.ErrorCode(err))
	}
}

func (c *Conn) heartbeat() {
	t := time.NewTicker(presence.Heartbeat)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			c.touchPresence()
		}
	}
}

func (c *Conn) touchPresence() {
	c.mu.Lock()
	var sessions []string
	for sid, sub := range c.subs {
		if sub.joined {
			sessions = append(sessions, sid)
		}
	}
	c.mu.Unlock()
	slices.Sort(sessions)
	expires := c.h.now().Add(presence.TTL)
	for _, sid := range sessions {
		if err := c.h.Presence.Store.Touch(c.ctx, sid, c.connID, expires); err != nil && c.ctx.Err() == nil {
			c.h.log().Warn("presence heartbeat failed", "session", sid, "err_code", tracing.ErrorCode(err))
		}
	}
}

// Done 在连接必须停止写出时关闭。
func (c *Conn) Done() <-chan struct{} { return c.ctx.Done() }

// Close 结束全部订阅与进行中的请求，并等待它们退出。
func (c *Conn) Close() {
	c.cancel()
	if cl := c.connectedCall(); cl != nil {
		cl.End(service.CallEndDisconnected)
	}
	c.wg.Wait()
}

// Handle 处理一条会话客户端消息；不属于会话客户端的消息返回 false。
func (c *Conn) Handle(m *v2.NodeMessage) bool {
	switch m := m.GetMsg().(type) {
	case *v2.NodeMessage_Subscribe:
		c.subscribe(m.Subscribe)
	case *v2.NodeMessage_Unsubscribe:
		c.unsubscribe(m.Unsubscribe.GetSessionId())
	case *v2.NodeMessage_Activity:
		if m.Activity.GetFocused() {
			c.touch()
		}
		c.activity(m.Activity)
	case *v2.NodeMessage_CallStart:
		c.touch()
		c.startCall(m.CallStart)
	case *v2.NodeMessage_CallAudio:
		if cl := c.activeCall(m.CallAudio.GetCallId()); cl != nil {
			cl.Audio(m.CallAudio.GetPcm())
		}
	case *v2.NodeMessage_CallControl:
		if m.CallControl.GetAction() == v2.CallAction_CALL_ACTION_HANGUP && c.hangUpStarting(m.CallControl.GetCallId()) {
			break
		}
		if cl := c.activeCall(m.CallControl.GetCallId()); cl != nil {
			cl.Control(m.CallControl)
		}
	case *v2.NodeMessage_PlaybackAck:
		if c.id.StreamFeatures.GetVersion() != 0 {
			if cl := c.connectedCall(); cl != nil {
				cl.PlaybackAck(c.id.DeviceID, m.PlaybackAck)
			}
		}
	case *v2.NodeMessage_Request:
		if c.h.AllowRequest != nil && !c.h.AllowRequest(c.id.BusinessLine, c.id.EndUser) {
			_ = c.send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Response{Response: &v2.ClientResponse{
				RequestId: m.Request.GetRequestId(),
				Error:     &v2.ClientError{Code: "rate_limited", Message: "rate limit exceeded"},
			}}})
			return true
		}
		if _, ok := m.Request.GetOp().(*v2.ClientRequest_CreateSession); !ok {
			c.touch()
		}
		select {
		case c.inflight <- struct{}{}:
		case <-c.ctx.Done():
			return true
		}
		c.wg.Go(func() {
			defer func() { <-c.inflight }()
			_ = c.send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Response{Response: c.h.Request(c.ctx, c.id, m.Request)}})
		})
	default:
		return false
	}
	return true
}

func (c *Conn) subscribe(sub *v2.Subscribe) {
	sid := sub.GetSessionId()
	if c.h.ClientAccess != nil && !c.h.ClientAccess.AllowsRoute(clientPrincipal(c.id), auth.RouteSessionsStream) {
		c.ended(sid, "forbidden")
		return
	}
	c.mu.Lock()
	s := &subscription{after: sub.GetAfterSeq()}
	if old := c.subs[sid]; old != nil {
		s.focused, s.typingUntil = old.focused, old.typingUntil
		if old.cancel != nil {
			old.cancel()
		}
	} else if len(c.subs) >= MaxSubscriptions {
		c.mu.Unlock()
		c.ended(sid, "limit")
		return
	}
	c.subs[sid] = s
	if !c.running[sid] {
		c.running[sid] = true
		c.wg.Go(func() { c.runSubscription(sid) })
	}
	c.mu.Unlock()
}

func (c *Conn) runSubscription(sid string) {
	for {
		c.mu.Lock()
		s := c.subs[sid]
		if s == nil || c.ctx.Err() != nil {
			delete(c.subs, sid)
			delete(c.running, sid)
			c.mu.Unlock()
			return
		}
		ctx, cancel := context.WithCancel(c.ctx)
		s.cancel = cancel
		c.mu.Unlock()

		reason := c.stream(ctx, s, sid)
		cancel()
		c.mu.Lock()
		mine := c.subs[sid] == s
		if mine {
			delete(c.subs, sid)
		}
		c.mu.Unlock()
		if mine && reason != "" && c.ctx.Err() == nil {
			c.ended(sid, reason)
		}
	}
}

func (c *Conn) unsubscribe(sid string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.subs[sid]; s != nil && s.cancel != nil {
		s.cancel()
	}
	delete(c.subs, sid)
}

func (c *Conn) ended(sid, reason string) {
	_ = c.send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_SubscriptionEnded{SubscriptionEnded: &v2.SubscriptionEnded{
		SessionId: sid, Reason: reason}}})
}

func (c *Conn) stream(ctx context.Context, s *subscription, sid string) string {
	h := c.h
	st, err := h.load(ctx, c.id, sid)
	if errors.Is(err, service.ErrNotFound) || errors.Is(err, shard.ErrInvalidID) {
		return "not_found"
	}
	if err == nil && h.Presence != nil {
		defer func() {
			if err := h.Presence.Store.Remove(context.WithoutCancel(ctx), sid, c.connID); err != nil {
				h.log().Warn("presence remove failed", "session", sid, "err_code", tracing.ErrorCode(err))
			}
		}()
		err = c.join(ctx, s, sid)
	}
	if err == nil {
		sink := &sink{send: c.send, features: c.id.StreamFeatures}
		src := feed.Source{Log: h.Service.Store.Log, Live: h.Live, Deletions: h.Service.Deletions, Hub: h.Feeds}
		streamCtx := ctx
		if h.Presence != nil {
			var cancel context.CancelFunc
			streamCtx, cancel = context.WithCancel(ctx)
			var wg sync.WaitGroup
			wg.Go(func() { defer cancel(); c.pushPresence(streamCtx, sid) })
			defer wg.Wait()
			defer cancel()
		}
		err = src.StreamInteractions(streamCtx, st, s.after, sink)
	}
	switch {
	case ctx.Err() != nil:
		return ""
	case errors.Is(err, feed.ErrDeleted):
		return "deleted"
	case errors.Is(err, feed.ErrLiveDisconnected):
		c.cancel()
		return ""
	}
	h.log().Warn("subscription failed", "session", sid, "err_code", tracing.ErrorCode(err))
	return "error"
}

type sink struct {
	send     func(*v2.GatewayMessage) error
	features *v2.StreamFeatures
	current  live.Delta
}

func (k *sink) Event(e *v2.Event) error {
	if current := k.current; current.RunID != "" {
		switch p := e.GetPayload().(type) {
		case *v2.Event_OutputDelivered:
			if e.GetSeq() > current.AfterSeq && p.OutputDelivered.GetExecId() == current.RunID {
				k.current = live.Delta{}
			}
		case *v2.Event_OutputBlocked:
			if e.GetSeq() > current.AfterSeq && p.OutputBlocked.GetExecId() == current.RunID {
				k.current = live.Delta{}
			}
		case *v2.Event_ProposalAccepted:
			if p.ProposalAccepted.GetExecId() == current.RunID {
				k.current = live.Delta{}
			}
		case *v2.Event_ExecutionInterrupted:
			if p.ExecutionInterrupted.GetExecId() == current.RunID {
				k.current = live.Delta{}
			}
		}
	}
	return k.send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Event{Event: e}})
}

func (k *sink) Delta(d live.Delta) error {
	sameDraft := k.current.RunID == d.RunID && k.current.Attempt == d.Attempt && k.current.AfterSeq == d.AfterSeq
	same := sameDraft && k.current.StreamID == d.StreamID && k.current.Generation == d.Generation
	if cancelled := d.Cancellation(); cancelled != nil {
		if k.features.GetVersion() != 0 {
			return k.send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_StreamCancelled{StreamCancelled: cancelled}})
		}
		if !same {
			return nil
		}
		d.End = true
	}
	if d.End {
		if same {
			k.current = live.Delta{}
		}
		if !same && k.features.GetVersion() == 0 {
			return nil
		}
	} else {
		if !same && sameDraft && k.features.GetVersion() == 0 {
			d.Snapshot = true
		}
		k.current = d
		k.current.Text, k.current.Reasoning = "", ""
	}
	return k.send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_Delta{Delta: d.Proto()}})
}

func (sink) Ping() error  { return nil }
func (sink) Flush() error { return nil }

func owned(ctx context.Context, id Identity) context.Context {
	return service.WithAccess(ctx, func(bl, eu string) bool { return bl == id.BusinessLine && eu == id.EndUser })
}

func (h *Handler) load(ctx context.Context, id Identity, sid string) (*session.State, error) {
	st, err := h.Service.Load(ctx, sid)
	if err == nil && (st.Created.GetBusinessLine() != id.BusinessLine || st.Created.GetEndUser() != id.EndUser) {
		err = fmt.Errorf("%w: session %s", service.ErrNotFound, sid)
	}
	return st, err
}

func (c *Conn) activeCall(id string) *call.Call {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.call == nil || c.call.id != id {
		return nil
	}
	return c.call.c
}

func (c *Conn) connectedCall() *call.Call {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.call == nil {
		return nil
	}
	return c.call.c
}

func intersectStreamFeatures(connection, player *v2.StreamFeatures) *v2.StreamFeatures {
	version := min(connection.GetVersion(), player.GetVersion())
	if version == 0 {
		return nil
	}
	return &v2.StreamFeatures{
		Version: version, ReceivedAck: connection.GetReceivedAck() && player.GetReceivedAck(),
		RenderedSampleAck: connection.GetRenderedSampleAck() && player.GetRenderedSampleAck(),
	}
}

func (c *Conn) startCall(m *v2.CallStart) {
	fail := func(err error) {
		_ = c.send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_CallEvent{CallEvent: &v2.CallEvent{CallId: m.GetCallId(),
			Kind: &v2.CallEvent_Error{Error: c.h.clientError(err)}}}})
	}
	if c.h.ClientAccess != nil && !c.h.ClientAccess.AllowsRoute(clientPrincipal(c.id), auth.RouteSessionsSpeech) {
		fail(fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsSpeech))
		return
	}
	if c.h.Calls == nil {
		fail(call.ErrNotSupported)
		return
	}
	c.mu.Lock()
	if c.call != nil {
		c.mu.Unlock()
		fail(fmt.Errorf("%w: a call is already in progress on this connection", service.ErrConflict))
		return
	}
	ctx, cancel := context.WithCancel(c.ctx)
	slot := &callSlot{id: m.GetCallId(), cancel: cancel}
	c.call = slot
	c.mu.Unlock()
	release := func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.call == slot {
			c.call = nil
		}
		return slot.hungUp
	}
	c.wg.Go(func() {
		defer cancel()
		out := func(e *v2.CallEvent) error {
			if e.GetEnded() != nil {
				release()
			}
			return c.send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_CallEvent{CallEvent: e}})
		}
		req := call.StartRequest{
			SessionID: m.GetSessionId(), CallID: m.GetCallId(), DeviceID: c.id.DeviceID,
			Features: intersectStreamFeatures(c.id.StreamFeatures, m.GetPlayerFeatures()),
		}
		req.Connected = func(cl *call.Call) {
			c.mu.Lock()
			slot.c = cl
			hungUp := slot.hungUp
			c.mu.Unlock()
			switch {
			case c.ctx.Err() != nil:
				cl.End(service.CallEndDisconnected)
			case hungUp:
				cl.End(service.CallEndHangup)
			}
		}
		if req.Features != nil {
			req.Cancelled = func(cancelled *v2.StreamCancelled) error {
				return c.send(&v2.GatewayMessage{Msg: &v2.GatewayMessage_StreamCancelled{StreamCancelled: cancelled}})
			}
		}
		var cl *call.Call
		_, err := c.h.load(ctx, c.id, m.GetSessionId())
		if err == nil {
			cl, err = c.h.Calls.Start(ctx, req, out)
		}
		if err != nil {
			if release() {
				_ = out(&v2.CallEvent{CallId: m.GetCallId(), Kind: &v2.CallEvent_Ended{Ended: &v2.CallEnded{CallId: m.GetCallId(), Reason: service.CallEndHangup}}})
			} else {
				fail(err)
			}
			return
		}
		<-cl.Done()
		release()
	})
}

func (c *Conn) hangUpStarting(callID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	slot := c.call
	if slot == nil || slot.id != callID || slot.c != nil {
		return false
	}
	slot.hungUp = true
	slot.cancel()
	return true
}
