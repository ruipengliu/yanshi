// Package gateway 装配 L2 传输网关对象图（HTTP/SSE/WebSocket/语音/通话/步令牌模型代理），
// 仅依赖纯 L0 wiring.Kernel 与 L0/L1/L2 公共契约。
package gateway

import (
	"context"
	"net/http"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/gateway/channel"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/gateway/speech"
	"github.com/ruipengliu/yanshi/internal/gateway/wsgateway"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
)

// Options 配置 L2 网关装配时的可选策略与扩展处理器。
type Options struct {
	// Orchestrator 为 nil 时默认使用跨进程 RemoteOrchestrator（通过 Target.Call.PrepareURL 调用）。
	// 自定义工具输入语义时，各角色须同步配置 wiring.Options.RecoverCallTools。
	Orchestrator         callapi.Orchestrator
	Console              http.Handler
	Extensions           map[string]http.Handler
	Ready                func(context.Context) error
	ReadyHandler         http.Handler
	ExecutionNegotiation http.Handler
	ExecutionMandatory   v2.MandatoryValidator
	OutboxWait           time.Duration
	OutboxRecheck        time.Duration
	PingInterval         time.Duration
	MaxHandshakes        int
	HandshakeWait        time.Duration
	MaxCallBacklog       int
	EvidenceWindow       time.Duration
	PlaybackGrace        time.Duration
	DisableSchedules     bool
	DisableRealtime      bool
}

// Runtime 持有装配完成的 L2 网关组件。
type Runtime struct {
	Kernel   *wiring.Kernel
	Speech   *speech.Service
	Calls    *call.Manager
	Models   *modelapi.Endpoint
	HTTP     *httpapi.Server
	Channels *channel.Handler
	WS       *wsgateway.Gateway
	Feeds    *feed.Hub

	opts Options
}

// New 在纯 L0 wiring.Kernel 之上装配完整的 L2 网关运行面。
func New(k *wiring.Kernel, opts Options) *Runtime {
	kopts := k.Options()
	feeds := &feed.Hub{Log: k.Stores.Log, Tracer: kopts.Observability.Tracer}
	var sp *speech.Service
	if k.ModelGateway != nil && k.ModelGateway.Speech != nil {
		sp = &speech.Service{
			Sessions: k.Service,
			Gateway:  k.ModelGateway,
			Logger:   kopts.Observability.Logger,
		}
	}
	var calls *call.Manager
	if !opts.DisableRealtime {
		orch := opts.Orchestrator
		if orch == nil {
			orch = call.RemoteOrchestrator{Targets: kopts.Targets, HTTP: kopts.HTTPClient}
		}
		feedSrc := feed.Source{
			Log:       k.Stores.Log,
			Live:      kopts.Observability.Live,
			Deletions: k.Stores.Deletions,
			Clock:     kopts.Clock,
			Hub:       feeds,
			Tracer:    kopts.Observability.Tracer,
		}
		if k.Service != nil && k.Service.Policy != nil {
			feedSrc.WatchAuthority = k.Service.Policy.WatchAuthority
		}
		calls = &call.Manager{
			Service:               k.Service,
			Gateway:               k.ModelGateway,
			Orchestrator:          orch,
			AllowedRealtimeModels: k.AllowedRealtimeModels,
			Feed:                  feedSrc,
			MaxBacklog:            opts.MaxCallBacklog,
			EvidenceWindow:        opts.EvidenceWindow,
			PlaybackGrace:         opts.PlaybackGrace,
			Logger:                kopts.Observability.Logger,
		}
	}
	models := &modelapi.Endpoint{
		Tracer:  kopts.Observability.Tracer,
		Gateway: k.ModelGateway,
		IDs:     kopts.IDs("use"),
		Logger:  kopts.Observability.Logger,
		VerifyStepToken: func(token string) (string, string, error) {
			binding, _, err := k.Service.VerifyStepToken(token)
			if err != nil {
				return "", "", err
			}
			return binding.BusinessLine, binding.EndUser, nil
		},
		AuthorizeExecution: func(ctx context.Context, token string) (modelapi.ExecutionModelGrant, error) {
			st, binding, lifetime, tgt, err := k.AuthorizeModelStep(ctx, token)
			if err != nil {
				return modelapi.ExecutionModelGrant{}, err
			}
			return modelapi.ExecutionModelGrant{
				SessionID:     binding.SessionID,
				ExecID:        binding.ExecID,
				ExecEpoch:     binding.ExecEpoch,
				ThroughSeq:    st.Seq,
				BusinessLine:  binding.BusinessLine,
				EndUser:       binding.EndUser,
				Target:        st.Target,
				ExpiresAt:     lifetime.ExpiresAt,
				AllowedModels: slices.Clone(tgt.AllowedModels),
				AllowedSpeech: slices.Clone(tgt.AllowedRealtimeModels),
				WatchDelta: func(watchCtx context.Context) policy.AuthorityWatch {
					return k.WatchModelStep(watchCtx, st)
				},
			}, nil
		},
	}

	ch := &channel.Handler{
		Service:      k.Service,
		Live:         kopts.Observability.Live,
		Push:         k.Stores.Push,
		Feeds:        feeds,
		Clock:        kopts.Clock,
		IDs:          kopts.IDs("conn"),
		Logger:       kopts.Observability.Logger,
		ClientAccess: kopts.Security.ClientAccess,
	}
	if calls != nil {
		ch.Calls = calls
	}
	if k.Stores.Presence != nil {
		ch.Presence = &presence.Service{Store: k.Stores.Presence, Deletions: k.Stores.Deletions, Clock: kopts.Clock}
	}
	ws := &wsgateway.Gateway{
		CheckExecution: func(ctx context.Context, nc *node.Conn, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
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
	var httpSpeech httpapi.Speech
	if sp != nil {
		httpSpeech = sp
	}
	httpSrv := &httpapi.Server{
		Outbox:               k.Stores.Outbox,
		OutboxTokens:         kopts.Security.OutboxTokens,
		OutboxWait:           opts.OutboxWait,
		OutboxRecheck:        opts.OutboxRecheck,
		Auth:                 kopts.Security.Auth,
		ClientAccess:         kopts.Security.ClientAccess,
		Service:              k.Service,
		ModelEndpoint:        models,
		KernelJWKS:           jwks,
		ExecutionNegotiation: neg,
		ExecutionMandatory:   opts.ExecutionMandatory,
		DecideRequest:        k.DecideRequest,
		Live:                 kopts.Observability.Live,
		Nodes:                k.Stores.Dir,
		Artifacts:            k.Artifacts,
		Targets:              kopts.Targets,
		Grants:               k.Grants,
		Usage:                k.Stores.Usage,
		Feeds:                feeds,
		Faults:               kopts.Observability.Injector,
		Speech:               httpSpeech,
		DisableSchedules:     opts.DisableSchedules || kopts.Limits.DisableSchedules,
		Logger:               kopts.Observability.Logger,
	}
	return &Runtime{
		Kernel:   k,
		Speech:   sp,
		Calls:    calls,
		Models:   models,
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
		}
		if r.WS != nil {
			r.WS.AcquireStream = nil
		}
		return
	}
	if r.Channels != nil && r.Channels.AllowRequest == nil {
		r.Channels.AllowRequest = func(businessLine, endUser string) bool {
			release, ok := rl.Acquire(businessLine, endUser, false)
			if ok {
				release()
			}
			return ok
		}
	}
	if r.WS != nil {
		r.WS.AcquireStream = rl.AcquireStream
	}
}

// Handler 返回挂载了 /v2/* HTTP/SSE、WebSocket (/v2/connect, /v2/nodes/connect)、
// /livez、/readyz、可选调试控制台与可选扩展路由的根 HTTP 处理器。
func (r *Runtime) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", r.HTTP.Handler())
	mux.Handle("/v2/connect", r.WS)
	mux.Handle("/v2/nodes/connect", r.WS)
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
	if r.opts.Console != nil {
		mux.Handle("/console", r.opts.Console)
		mux.Handle("/console/", r.opts.Console)
	}
	for pattern, h := range r.opts.Extensions {
		if h != nil {
			mux.Handle(pattern, h)
		}
	}
	return mux
}

// Shutdown 停止接受新 WebSocket 握手并排空现有连接。
func (r *Runtime) Shutdown() {
	if r == nil || r.WS == nil {
		return
	}
	r.WS.Shutdown()
}
