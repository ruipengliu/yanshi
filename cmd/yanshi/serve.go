package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	adaptera2a "github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func serveLogger(out io.Writer, format string) (*slog.Logger, error) {
	switch format {
	case "text":
		return slog.New(slog.NewTextHandler(out, nil)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(out, nil)), nil
	default:
		return nil, errors.New("-log-format requires text or json")
	}
}

func serve(args []string) error {
	cfg, err := parseServeConfig(args)
	if err != nil {
		return err
	}
	roles := cfg.roles
	logger, err := serveLogger(os.Stderr, cfg.logFormat)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	adapterToken := os.Getenv("YANSHI_ADAPTER_TOKEN")
	listenAdapter, err := adapterListenAddr(roles, cfg.adapterAddr, adapterToken)
	if err != nil {
		return err
	}
	mcpSource, mcpConn, err := configureMCPAccess(roles, cfg.mcpDir, cfg.adapterURL, adapterToken, nil, logger)
	if err != nil {
		return err
	}
	if err := cfg.validateMCPControlled(mcpConn); err != nil {
		return err
	}
	if cfg.a2aConfig != "" && len(roles) == 1 {
		if len(mcpConn.Servers) != 0 {
			return errors.New("run an independent A2A adapter with an empty MCP directory")
		}
		a2a, closeA2A, err := configureA2A(ctx, cfg, adapterToken, nil, logger)
		if err != nil {
			return err
		}
		defer closeA2A()
		ln, err := bindAdapter(listenAdapter, adapterToken)
		if err != nil {
			return err
		}
		defer func() { _ = ln.Close() }()
		logger.Info("adapter serving", "addr", ln.Addr().String())
		return serveRolesWithTimeout(ctx, stop, httpShutdownTimeout(cfg.drainTimeout), roleServer{"adapter", ln, &http.Server{Handler: a2a, ReadHeaderTimeout: 10 * time.Second}})
	}

	setup, err := prepareRuntime(cfg, mcpSource, logger)
	if err != nil {
		return err
	}
	if setup.traceExporter != nil {
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if serr := setup.traceExporter.Shutdown(shutdownCtx); serr != nil {
				logger.Warn("otlp trace exporter shutdown failed", "err_code", tracing.ErrorCode(serr))
			}
			cancel()
		}()
	}
	if setup.jwtVerifier != nil && setup.jwtVerifier.HasJWKS() {
		setup.jwtVerifier.StartJWKSRefresh(ctx, auth.DefaultJWKSInterval, func(err error) {
			logger.Warn("business line jwks refresh failed", "err_code", tracing.ErrorCode(err))
		})
	}
	var localA2A adaptera2a.Handler
	localCheck := &localA2ACheck{}
	if cfg.a2aConfig != "" {
		var closeA2A func()
		localA2A, closeA2A, err = configureA2A(ctx, cfg, adapterToken, localCheck, logger)
		if err != nil {
			return err
		}
		defer closeA2A()
	}
	if err := setup.configureA2AWorker(ctx, cfg, adapterToken, localA2A.Adapter); err != nil {
		return err
	}
	if err := setup.configureExternalAdapters(ctx, cfg); err != nil {
		return err
	}
	var listeners roleListeners
	defer listeners.close()
	if err := listeners.bind(cfg, listenAdapter, adapterToken); err != nil {
		return err
	}
	if shouldStartDevDecider(cfg, setup.targets) {
		devTarget, closeDevDecider, err := startDevDecider()
		if err != nil {
			return err
		}
		// 置于 wg.Wait() 之后关闭（LIFO defer），保证 Worker 排空前默认目标仍可用。
		defer closeDevDecider()
		if err := setup.targets.Register(devTarget); err != nil {
			return fmt.Errorf("register default dev target: %w", err)
		}
		setup.devTarget = devTarget
		logger.Info(`default dev target "assistant" active; run 'yanshi chat' or open /console`,
			"business_line", devTarget.BusinessLine, "target", devTarget.ID, "decider_url", devTarget.Decider.URL)
	}

	opts := &setup.opts
	// 存储与内部实时总线使用独立上下文，防止 SIGTERM 取消 ctx 后在 Worker 排空期提前中断 PG LISTEN 通知。
	storageCtx, stopStorage := context.WithCancel(context.Background())
	b, closeStorage, err := cfg.openStorage(storageCtx, opts.Clock, logger)
	if err != nil {
		stopStorage()
		return err
	}
	defer func() {
		stopStorage()
		closeStorage()
	}()
	opts.Limits.Meter, opts.Limits.Quotas = b.metering(setup.prices, setup.limits, logger)
	var started atomic.Bool
	ready := &readiness{st: b, roles: roles, serving: func() bool { return started.Load() && ctx.Err() == nil }}
	blobs, provider, err := cfg.openArtifacts(ctx)
	if err != nil {
		return err
	}
	opts.Blobs = blobs
	proc := ids.Random()()[:8]
	var servers []roleServer
	local := live.NewMemBusWithDeletions(storageCtx, b.Deletions)
	opts.Observability.Live, opts.Observability.LiveEndpoint = local, listeners.peerEndpoint
	if listeners.peer != nil {
		var srv *http.Server
		opts.Observability.Live, srv = peerServer(storageCtx, opts.Observability.LiveEndpoint, local, b.Log, ready, logger)
		servers = append(servers, roleServer{"peer", listeners.peer, srv})
	}

	kernel := wiring.New(b.Stores, *opts)
	localCheck.svc = kernel.Service
	if mcpConn != nil {
		mcpConn.Artifacts = kernel.Artifacts
		defer mcpConn.Close()
		// 仅登记 A2A 时，独立的公钥与本地复核配置无需满足 MCP 的远程复核要求。
		if cfg.a2aConfig == "" || len(mcpConn.Servers) > 0 {
			if err := cfg.configureMCPControlled(ctx, mcpConn, kernel); err != nil {
				return err
			}
		}
	}
	if listeners.adapter != nil {
		handler := http.NewServeMux()
		handler.Handle("/", serveAdapterMux(mcpConn, adapterToken))
		if localA2A.Adapter != nil {
			handler.Handle(adaptera2a.HTTPPrefix, localA2A)
		}
		srv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 120 * time.Second}
		servers = append(servers, roleServer{"adapter", listeners.adapter, srv})
	}
	if err := cfg.configureAdmission(kernel, opts.Clock); err != nil {
		return err
	}

	var wg sync.WaitGroup
	if listeners.gateway != nil {
		srv, gw := setup.gatewayServer(cfg, kernel, ready)
		servers = append(servers, roleServer{"gateway", listeners.gateway, srv})
		wg.Go(func() {
			<-ctx.Done()
			gw.Shutdown()
		})
	}
	cfg.startWorkers(ctx, &wg, kernel, proc)
	setup.startMaintenance(ctx, &wg, cfg, kernel, proc, provider)
	if strings.TrimSpace(cfg.targetsDirs) != "" {
		hupCh := make(chan os.Signal, 1)
		signal.Notify(hupCh, syscall.SIGHUP)
		wg.Go(func() {
			defer signal.Stop(hupCh)
			for {
				select {
				case <-ctx.Done():
					return
				case <-hupCh:
					_ = reloadServeTargets(cfg, setup, logger)
				}
			}
		})
	}
	started.Store(true)
	logger.Info("yanshi serving", "roles", cfg.rolesFlag, "addr", cfg.addr, "auth", cfg.authMode, "process", proc,
		"workers", cfg.workers, "interactive_workers", cfg.interactiveWorkers, "storage", cfg.storageKind,
		"blob", cfg.blobKind, "console", cfg.consoleOn, "live_endpoint", opts.Observability.LiveEndpoint)
	if listeners.adapter != nil {
		logger.Info("adapter serving", "addr", listeners.adapter.Addr().String())
	}
	err = serveRolesWithTimeout(ctx, stop, httpShutdownTimeout(cfg.drainTimeout), servers...)
	wg.Wait()
	stopStorage()
	return err
}
