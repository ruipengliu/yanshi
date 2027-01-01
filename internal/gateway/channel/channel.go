// Package channel 是 Connection 的会话客户端角色：
// 在同一条连接上订阅多个 Session 的事件流，并执行客户端请求（创建 Session、输入、中断、审批、取消效果、响应交互、关闭）。
// 它与传输无关：wsgateway 负责收发帧，测试可以直接驱动 Conn。
package channel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/errclass"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// MaxSubscriptions 限制一条连接同时订阅的 Session 数。
const MaxSubscriptions = 32

// maxInflight 限制一条连接同时执行的请求数：避免慢操作阻塞同一连接上的设备结果。
const maxInflight = 8

// Identity 是连接认证得到的 EndUser 与设备；会话客户端只能访问该 EndUser 在该业务线下的 Session。
type Identity struct {
	BusinessLine string
	EndUser      string
	DeviceID     string
	Label        string
	Kind         string
	AuthzVersion uint64
	Claims       *auth.ExternalClaims
}

type Handler struct {
	Service *service.Service
	Live    live.Bus
	// Feeds 非 nil 时，本进程同一 Session 的事件流共用一个读者（feed.Hub）。
	Feeds *feed.Hub
	Clock clock.Clock
	// IDs 生成连接 ID，默认随机。
	IDs          ids.Generator
	Logger       *slog.Logger
	ClientAccess auth.ClientAccessPolicy
	// AuthzChecker 非 nil 时在每次请求与订阅前复核当前授权版本是否仍有效。
	AuthzChecker auth.AuthzVersionChecker
	// AllowRequest 非 nil 时在处理客户端请求（NodeMessage_Request）前执行限流检查。
	AllowRequest func(businessLine, endUser string) bool
	// AllowRequestContext 优先于 AllowRequest，透传连接上下文给外部限流策略。
	AllowRequestContext func(ctx context.Context, businessLine, endUser string) bool
	// IsUnavailable 非 nil 时识别第三方存储后端的瞬时不可用错误。
	IsUnavailable func(error) bool
}

var errForbidden = errclass.ErrForbidden

func clientPrincipal(id Identity) auth.Principal {
	return auth.Principal{BusinessLine: id.BusinessLine, EndUser: id.EndUser}.
		WithAuthzVersion(id.AuthzVersion).
		WithClaims(id.Claims)
}

func (h *Handler) log() *slog.Logger {
	if h.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return h.Logger
}

// Conn 是一条连接上的会话客户端状态。send 可被多个 goroutine 并发调用，须自行串行化。
type Conn struct {
	h      *Handler
	id     Identity
	connID string
	send   func(*v1.GatewayMessage) error

	ctx      context.Context
	cancel   context.CancelFunc
	inflight chan struct{}
	wg       sync.WaitGroup

	mu      sync.Mutex
	subs    map[string]*subscription
	running map[string]bool
}

type subscription struct {
	after  uint64
	cancel context.CancelFunc
}

// Open 为一条已认证的连接创建会话客户端状态；连接结束时调用 Close。
func (h *Handler) Open(ctx context.Context, id Identity, send func(*v1.GatewayMessage) error) *Conn {
	ctx, cancel := context.WithCancel(ctx)
	gen := h.IDs
	if gen == nil {
		gen = ids.Random()
	}
	return &Conn{
		h: h, id: id, connID: "conn_" + gen(), send: send, ctx: ctx, cancel: cancel,
		inflight: make(chan struct{}, maxInflight), subs: map[string]*subscription{}, running: map[string]bool{},
	}
}

// Done 在连接必须停止写出时关闭。
func (c *Conn) Done() <-chan struct{} { return c.ctx.Done() }

// Close 结束全部订阅与进行中的请求，并等待它们退出。
func (c *Conn) Close() {
	c.cancel()
	c.wg.Wait()
}

// Handle 处理一条会话客户端消息；不属于会话客户端的消息返回 false。
func (c *Conn) Handle(m *v1.NodeMessage) bool {
	switch m := m.GetMsg().(type) {
	case *v1.NodeMessage_Subscribe:
		c.subscribe(m.Subscribe)
	case *v1.NodeMessage_Unsubscribe:
		c.unsubscribe(m.Unsubscribe.GetSessionId())
	case *v1.NodeMessage_Request:
		allowed := true
		if c.h.AllowRequestContext != nil {
			allowed = c.h.AllowRequestContext(c.ctx, c.id.BusinessLine, c.id.EndUser)
		} else if c.h.AllowRequest != nil {
			allowed = c.h.AllowRequest(c.id.BusinessLine, c.id.EndUser)
		}
		if !allowed {
			_ = c.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_Response{Response: &v1.ClientResponse{
				RequestId: m.Request.GetRequestId(),
				Error:     &v1.ClientError{Code: errclass.WSRateLimited, Message: "rate limit exceeded"},
			}}})
			return true
		}
		select {
		case c.inflight <- struct{}{}:
		case <-c.ctx.Done():
			return true
		}
		c.wg.Go(func() {
			defer func() { <-c.inflight }()
			resp := c.h.Request(c.ctx, c.id, m.Request)
			_ = c.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_Response{Response: resp}})
			if resp.GetError().GetCode() == errclass.WSUnauthenticated {
				c.cancel()
			}
		})
	default:
		return false
	}
	return true
}

func (c *Conn) subscribe(sub *v1.Subscribe) {
	sid := sub.GetSessionId()
	p := clientPrincipal(c.id)
	if c.h.AuthzChecker != nil && !c.h.AuthzChecker.IsAuthzCurrent(p) {
		c.ended(sid, errclass.WSUnauthenticated)
		c.cancel()
		return
	}
	if c.h.ClientAccess != nil && !c.h.ClientAccess.AllowsRoute(p, auth.RouteSessionsStream) {
		c.ended(sid, "forbidden")
		return
	}
	c.mu.Lock()
	s := &subscription{after: sub.GetAfterSeq()}
	if old := c.subs[sid]; old != nil {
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
	_ = c.send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_SubscriptionEnded{SubscriptionEnded: &v1.SubscriptionEnded{
		SessionId: sid, Reason: reason}}})
}

func (c *Conn) stream(ctx context.Context, s *subscription, sid string) string {
	h := c.h
	st, err := h.load(ctx, c.id, sid)
	if errors.Is(err, service.ErrNotFound) {
		return "not_found"
	}
	if err == nil {
		src := feed.Source{Log: h.Service.Store.History(), Live: h.Live, Deletions: h.Service.Deletions, Clock: h.Clock, Hub: h.Feeds}
		if h.Service.Policy != nil {
			src.WatchAuthority = h.Service.Policy.WatchAuthority
		}
		err = src.StreamInteractions(ctx, st, s.after, streamSink(c.send))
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

// 草稿的代次、取消和提交顺序由 feed 统一裁决，连接只负责封装并发送。
type streamSink func(*v1.GatewayMessage) error

func (send streamSink) Event(e *v1.Event) error {
	return send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_Event{Event: e}})
}

func (send streamSink) Delta(d live.Delta) error {
	if cancelled := d.Cancellation(); cancelled != nil {
		return send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_StreamCancelled{StreamCancelled: cancelled}})
	}
	return send(&v1.GatewayMessage{Msg: &v1.GatewayMessage_Delta{Delta: d.Proto()}})
}

func (streamSink) Ping() error  { return nil }
func (streamSink) Flush() error { return nil }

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
