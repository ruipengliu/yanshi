package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"yanshi/internal/agent/bridge"
	"yanshi/internal/app"
	"yanshi/internal/channel"
	"yanshi/internal/eventlog"
	"yanshi/internal/httpapi"
	"yanshi/internal/live"
	"yanshi/internal/live/peer"
	"yanshi/internal/metrics"
	"yanshi/internal/node/wsgateway"
	"yanshi/internal/presence"
	"yanshi/internal/webui"
)

// peerServer 暴露内部增量、指标和探针（ADR-0013）。长连接跟随进程取消，避免等待远端退订。
func peerServer(ctx context.Context, advertise string, local *live.MemBus, log eventlog.Log, ready http.Handler, logger *slog.Logger) (live.Bus, *http.Server) {
	token := os.Getenv("YANSHI_PEER_TOKEN")
	mux := http.NewServeMux()
	mux.Handle(peer.Path, peer.Handler{Local: local, Token: token})
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("GET /readyz", ready)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	bus := &peer.Bus{Local: local, Log: log, Self: advertise, Token: token, Logger: logger}
	return bus, srv
}

func (setup *runtimeSetup) gatewayServer(cfg *serveConfig, core *app.Core, ready http.Handler) (*http.Server, *wsgateway.Gateway) {
	opts := setup.opts
	b := core.Stores
	mux := http.NewServeMux()
	// 本进程同一 Session 的事件流（SSE、Connection 订阅、Call）共用一个读者。
	feeds := core.Calls.Feed.Hub
	core.Calls.PlaybackGrace = cfg.callPlaybackGrace
	connGW := &wsgateway.Gateway{
		Hub: core.Hub, Logger: opts.Logger,
		Channel: &channel.Handler{
			Service: core.Service, Live: opts.Live, Feeds: feeds,
			Presence: &presence.Service{Store: b.Presence, Deletions: b.Deletions, Clock: opts.Clock},
			Push:     b.Push, Calls: core.Calls, Clock: opts.Clock,
			Logger: opts.Logger, ClientAccess: setup.clientAccess,
		},
	}
	// 同一条连接兼任 Node 与会话客户端（ADR-0024）；/v1/nodes/connect 是早期路径，保留兼容。
	mux.Handle("/v1/connect", connGW)
	mux.Handle("/v1/nodes/connect", connGW)
	// 调试控制台（开发与演示，docs/guides/console.md）；/call 重定向到 /console。
	mux.Handle("/call", webui.Handler())
	mux.Handle("/console", webui.Handler())
	mux.Handle("/console/", webui.Handler())
	mux.Handle("/sdk/yanshi.js", webui.Handler())
	mux.Handle("GET /readyz", ready)
	api := &httpapi.Server{
		Auth: opts.OperationAuth, ClientAccess: setup.clientAccess, Service: core.Service,
		Outbox: b.Outbox, OutboxTokens: setup.outboxTokens, Oneshots: core.Oneshots,
		Live: opts.Live, Nodes: b.Dir, Artifacts: core.Artifacts, Memory: core.Memory,
		Usage: b.Usage, Feeds: feeds, Faults: opts.Injector, Speech: core.Speech, Logger: opts.Logger,
		ExecutionNegotiation: bridge.StandardProfile(bridge.TierL0Mediated).HTTPHandler(),
		ExecutionOptions:     core.ExecutionOptions}
	if core.LoopModels != nil {
		api.LoopModels = core.LoopModels
	}
	if opts.KernelKeys != nil {
		api.KernelJWKS = opts.KernelKeys.JWKSHandler()
		api.ModelEndpoint = core.LoopModels
	}
	mux.Handle("/", api.Handler())
	srv := &http.Server{
		Addr:              cfg.addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return srv, connGW
}
