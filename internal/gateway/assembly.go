// Package gateway 装配精简 L0 传输网关对象图（HTTP/SSE、WebSocket 与 Outbox），
// 仅依赖纯 L0 wiring.Kernel 与公共契约。
package gateway

import (
	"context"
	"net/http"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/channel"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/gateway/wsgateway"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
)

// Options 配置网关装配时的可选策略与扩展处理器。
type Options struct {
	Extensions           map[string]http.Handler
	Ready                func(context.Context) error
	ReadyHandler         http.Handler
	ExecutionNegotiation http.Handler
	ExecutionMandatory   v1.MandatoryValidator
	OutboxWait           time.Duration
	OutboxRecheck        time.Duration
	PingInterval         time.Duration
	MaxHandshakes        int
	HandshakeWait        time.Duration
	DisableSchedules     bool
}

// Runtime 持有装配完成的网关组件。
type Runtime struct {
	Kernel   *wiring.Kernel
	HTTP     *httpapi.Server
	Channels *channel.Handler
	WS       *wsgateway.Gateway
	Feeds    *feed.Hub

	opts Options
}

// New 在纯 L0 wiring.Kernel 之上装配网关运行面。
func New(k *wiring.Kernel, opts Options) *Runtime {
	kopts := k.Options()
	feeds := &feed.Hub{Log: k.Store.History(), Tracer: kopts.Observability.Tracer}

	var authzChecker auth.AuthzVersionChecker
	if checker, ok := kopts.Security.Auth.(auth.AuthzVersionChecker); ok {
		authzChecker = checker
	}
	ch := &channel.Handler{
		Service:       k.Service,
		Live:          kopts.Observability.Live,
		Feeds:         feeds,
		Clock:         kopts.Clock,
		IDs:           kopts.IDs("conn"),
		Logger:        kopts.Observability.Logger,
		ClientAccess:  kopts.Security.ClientAccess,
		AuthzChecker:  authzChecker,
		IsUnavailable: k.Stores.IsUnavailable,
	}
	ws := &wsgateway.Gateway{
		CheckExecution: func(ctx context.Context, nc *node.Conn, req *v1.ExecutionCheckRequest) (*v1.ExecutionCheckResponse, error) {
			return k.Service.CheckExecution(ctx, req, service.ExecutionCaller{Kind: service.CallerNode, BusinessLine: nc.BusinessLine, EndUser: nc.EndUser, NodeID: nc.NodeID})
		},
		Hub:           k.Hub,
		Channel:       ch,
		Logger:        kopts.Observability.Logger,
		PingInterval:  opts.PingInterval,
		MaxHandshakes: opts.MaxHandshakes,
		HandshakeWait: opts.HandshakeWait,
	}

	neg := opts.ExecutionNegotiation
	if neg == nil {
		neg = decider.StandardProfile(decider.TierL0Mediated).HTTPHandler()
	}
	var jwks http.Handler
	if kopts.Security.KernelKeys != nil {
		keys := kopts.Security.KernelKeys
		jwks = keys.JWKSHandler()
		// 密钥环没有独立代次，固定为 1，轮换以当前公钥集指纹为准。
		k.Hub.KeysetInfo = func() (string, uint64) {
			fp, err := auth.KeysetFingerprint(keys.JWKS())
			if err != nil {
				return "", 0
			}
			return fp, 1
		}
	}
	httpSrv := &httpapi.Server{
		Outbox:               k.Stores.Outbox,
		OutboxTokens:         kopts.Security.OutboxTokens,
		OutboxWait:           opts.OutboxWait,
		OutboxRecheck:        opts.OutboxRecheck,
		Auth:                 kopts.Security.Auth,
		ClientAccess:         kopts.Security.ClientAccess,
		Service:              k.Service,
		KernelJWKS:           jwks,
		ExecutionNegotiation: neg,
		ExecutionMandatory:   opts.ExecutionMandatory,
		DecideRequest:        k.DecideRequest,
		Live:                 kopts.Observability.Live,
		Nodes:                k.Stores.Dir,
		Artifacts:            k.Artifacts,
		Targets:              kopts.Targets,
		Feeds:                feeds,
		DisableSchedules:     opts.DisableSchedules || kopts.Limits.DisableSchedules,
		IsUnavailable:        k.Stores.IsUnavailable,
		Logger:               kopts.Observability.Logger,
	}
	return &Runtime{
		Kernel:   k,
		HTTP:     httpSrv,
		Channels: ch,
		WS:       ws,
		Feeds:    feeds,
		opts:     opts,
	}
}

// SetRateLimiter 将限流器同时接入 HTTP/SSE、WebSocket 客户端请求与并发流槽位（SSE + WebSocket 共享上限）。
func (r *Runtime) SetRateLimiter(rl httpapi.Limiter) {
	if r == nil {
		return
	}
	if r.HTTP != nil {
		r.HTTP.RateLimiter = rl
	}
	if rl == nil {
		if r.Channels != nil {
			r.Channels.AllowRequest = nil
			r.Channels.AllowRequestContext = nil
		}
		if r.WS != nil {
			r.WS.AcquireStream = nil
			r.WS.AcquireStreamContext = nil
		}
		return
	}
	cl, hasCtx := rl.(httpapi.ContextLimiter)
	if r.Channels != nil && r.Channels.AllowRequest == nil && r.Channels.AllowRequestContext == nil {
		if hasCtx {
			r.Channels.AllowRequestContext = func(ctx context.Context, businessLine, endUser string) bool {
				release, ok := cl.AcquireContext(ctx, businessLine, endUser, false)
				if ok {
					release()
				}
				return ok
			}
		} else {
			r.Channels.AllowRequest = func(businessLine, endUser string) bool {
				release, ok := rl.Acquire(businessLine, endUser, false)
				if ok {
					release()
				}
				return ok
			}
		}
	}
	if r.WS != nil {
		if hasCtx {
			r.WS.AcquireStreamContext = cl.AcquireStreamContext
			r.WS.AcquireStream = nil
		} else {
			r.WS.AcquireStream = rl.AcquireStream
			r.WS.AcquireStreamContext = nil
		}
	}
}

// DisconnectBusinessLines 在业务线热更新变更或移除时主动断开受影响的 WS 与 SSE 长连接。
func (r *Runtime) DisconnectBusinessLines(changed map[string]bool) {
	if r == nil || len(changed) == 0 {
		return
	}
	if r.WS != nil {
		r.WS.DisconnectBusinessLines(changed)
	}
	if r.HTTP != nil {
		r.HTTP.DisconnectBusinessLines(changed)
	}
}

// Handler 返回挂载了 /v1/* HTTP/SSE、WebSocket (/v1/connect, /v1/nodes/connect)、
// /livez、/readyz 与可选扩展路由的根 HTTP 处理器。
func (r *Runtime) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", r.HTTP.Handler())
	mux.Handle("/v1/connect", r.WS)
	mux.Handle("/v1/nodes/connect", r.WS)
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	if r.opts.ReadyHandler != nil {
		mux.Handle("GET /readyz", r.opts.ReadyHandler)
	} else if r.opts.Ready != nil {
		mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, req *http.Request) {
			if err := r.opts.Ready(req.Context()); err != nil {
				http.Error(w, "not ready", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
	}
	for pattern, h := range r.opts.Extensions {
		if h != nil {
			mux.Handle(pattern, h)
		}
	}
	return mux
}

// Shutdown 停止接受新 WebSocket 握手并排空现有 WS 与 SSE 长连接。
func (r *Runtime) Shutdown() {
	if r == nil {
		return
	}
	if r.HTTP != nil {
		r.HTTP.DisconnectAll()
	}
	if r.WS != nil {
		r.WS.Shutdown()
	}
}
