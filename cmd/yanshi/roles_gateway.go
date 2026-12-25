package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/console"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/live/peer"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

// peerServer 暴露内部增量、指标和探针。BaseContext 绑定存储上下文，确保 Worker 排空期间增量与监听连接不被 SIGTERM 提前中断；
// HTTP 关闭受 serveRolesWithTimeout 的排空超时（max(5s, drainTimeout)）约束。
func peerServer(ctx context.Context, advertise string, local *live.MemBus, log eventlog.Log, ready http.Handler, logger *slog.Logger) (live.Bus, *http.Server) {
	token := os.Getenv("YANSHI_PEER_TOKEN")
	mux := http.NewServeMux()
	mux.Handle(peer.Path, peer.Handler{Local: local, Token: token})
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("GET /readyz", ready)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 120 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	bus := &peer.Bus{Local: local, Log: log, Self: advertise, Token: token, Logger: logger}
	return bus, srv
}

func (setup *runtimeSetup) gatewayServer(cfg *serveConfig, kernel *wiring.Kernel, ready http.Handler) (*http.Server, *gateway.Runtime) {
	var consoleHandler http.Handler
	var extensions map[string]http.Handler
	if cfg.consoleOn {
		consoleHandler = console.Handler()
		extensions = map[string]http.Handler{
			"/call":          consoleHandler,
			"/sdk/yanshi.js": consoleHandler,
		}
	}
	rt := gateway.New(kernel, gateway.Options{
		ReadyHandler:  ready,
		Console:       consoleHandler,
		Extensions:    extensions,
		PlaybackGrace: cfg.callPlaybackGrace,
	})
	if cfg.gatewayUserRPS > 0 || cfg.gatewayLineRPS > 0 || cfg.gatewayMaxUserStreams > 0 {
		rt.HTTP.RateLimiter = httpapi.NewRateLimiter(httpapi.RateLimitConfig{
			UserRPS:        cfg.gatewayUserRPS,
			UserBurst:      cfg.gatewayUserBurst,
			LineRPS:        cfg.gatewayLineRPS,
			LineBurst:      cfg.gatewayLineBurst,
			MaxUserStreams: cfg.gatewayMaxUserStreams,
		})
	}
	if rl := rt.HTTP.RateLimiter; rl != nil && rt.Channels != nil && rt.Channels.AllowRequest == nil {
		rt.Channels.AllowRequest = func(businessLine, endUser string) bool {
			release, ok := rl.Acquire(businessLine, endUser, false)
			if ok {
				release()
			}
			return ok
		}
	}
	srv := &http.Server{
		Addr:              cfg.addr,
		Handler:           rt.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	return srv, rt
}
