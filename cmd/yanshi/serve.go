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

	adaptera2a "yanshi/internal/adapter/a2a"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/ids"
	"yanshi/internal/live"
	"yanshi/internal/realtime/volc"
	"yanshi/internal/speech"
)

func serveLogger(out io.Writer, format string) (*slog.Logger, error) {
	switch format {
	case "text":
		return slog.New(slog.NewTextHandler(out, nil)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(out, nil)), nil
	default:
		return nil, fmt.Errorf("-log-format: use text or json, got %q", format)
	}
}

// speechProvider 与实时语音共用 VOLC_SPEECH_API_KEY（docs/guides/speech.md）。
func speechProvider(logger *slog.Logger) speech.Provider {
	if key := os.Getenv("VOLC_SPEECH_API_KEY"); key != "" {
		logger.Info("speech provider configured", "provider", "volc")
		return &volc.Speech{APIKey: key}
	}
	return nil
}

func serve(args []string) error {
	return serveWithL1(args, runL1Server)
}

func serveWithL1(args []string, runL1 func(context.Context, string, http.Handler) error) error {
	cfg, err := parseServeConfig(args)
	if err != nil {
		return err
	}
	roles := cfg.roles
	l1Token := os.Getenv("YANSHI_L1_TOKEN")
	listenL1, err := l1ListenAddr(roles, cfg.l1Addr, l1Token)
	if err != nil {
		return err
	}
	logger, err := serveLogger(os.Stderr, cfg.logFormat)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if roles["l1"] && len(roles) == 1 {
		var dirs []string
		if cfg.agentDirs != "" {
			dirs = strings.Split(cfg.agentDirs, ",")
		}
		agents, _, err := agentdef.LoadDirs(dirs)
		if err != nil {
			return fmt.Errorf("load L1 agents: %w", err)
		}
		mux, err := l1Mux(agents, cfg.kernelURL, cfg.bridgeURL, l1Token, logger)
		if err != nil {
			return err
		}
		return runL1(ctx, listenL1, mux)
	}
	adapterToken := os.Getenv("YANSHI_ADAPTER_TOKEN")
	listenAdapter, err := adapterListenAddr(roles, cfg.adapterAddr, adapterToken)
	if err != nil {
		return err
	}
	mcpSource, mcpConn, err := configureMCPAccess(roles, cfg.mcpDir, cfg.adapterURL, adapterToken, nil, logger)
	if err != nil {
		return err
	}
	if cfg.a2aConfig != "" && len(roles) == 1 {
		if len(mcpConn.Servers) != 0 {
			return errors.New("run an independent A2A adapter with an empty MCP directory")
		}
		// 纯 A2A 适配器没有 L0 数据库、模型或签发私钥的初始化路径。
		ln, err := bindAdapter(listenAdapter, adapterToken)
		if err != nil {
			return err
		}
		defer ln.Close()
		a2a, closeA2A, err := configureA2A(ctx, cfg.a2aConfig, adapterToken, logger)
		if err != nil {
			return err
		}
		defer closeA2A()
		logger.Info("adapter serving", "addr", ln.Addr().String())
		return serveRoles(ctx, stop, roleServer{"adapter", ln, &http.Server{Handler: a2a, ReadHeaderTimeout: 10 * time.Second}})
	}

	setup, err := prepareRuntime(cfg, mcpSource, logger)
	if err != nil {
		return err
	}
	var l1Handler http.Handler
	if listenL1 != "" {
		l1Handler, err = l1Mux(setup.defs.agents, cfg.kernelURL, cfg.bridgeURL, l1Token, logger)
		if err != nil {
			return err
		}
	}
	var listeners roleListeners
	defer listeners.close()
	if err := listeners.bind(cfg, listenL1, listenAdapter, adapterToken); err != nil {
		return err
	}

	opts := &setup.opts
	b, closeStorage, err := cfg.openStorage(ctx, opts.Clock, logger)
	if err != nil {
		return err
	}
	defer closeStorage()
	opts.Meter, opts.Quotas = b.metering(setup.prices, setup.limits, logger)
	var started atomic.Bool
	ready := &readiness{st: b, roles: roles, serving: func() bool { return started.Load() && ctx.Err() == nil }}
	blobs, provider, err := cfg.openArtifacts(ctx)
	if err != nil {
		return err
	}
	opts.Blobs = blobs
	// 进程 ID 使 Worker 与控制器的 ID 在多进程部署中唯一，日志中的 worker_id 可以对应到进程。
	proc := ids.Random()()[:8]
	var servers []roleServer
	local := live.NewMemBusWithDeletions(ctx, b.Deletions)
	opts.Live, opts.LiveEndpoint = local, listeners.peerEndpoint
	if listeners.peer != nil {
		var srv *http.Server
		opts.Live, srv = peerServer(ctx, opts.LiveEndpoint, local, b.Log, ready, logger)
		servers = append(servers, roleServer{"peer", listeners.peer, srv})
	}

	core := app.NewCore(b.Stores, *opts)
	if mcpConn != nil {
		mcpConn.Artifacts, mcpConn.Log = core.Artifacts, b.Stores.Log
		defer mcpConn.Close()
	}
	if listeners.adapter != nil {
		handler := http.NewServeMux()
		handler.Handle("/", serveAdapterMux(mcpConn, adapterToken))
		if cfg.a2aConfig != "" {
			a2a, closeA2A, err := configureA2A(ctx, cfg.a2aConfig, adapterToken, logger)
			if err != nil {
				return err
			}
			defer closeA2A()
			handler.Handle(adaptera2a.HTTPPrefix, a2a)
		}
		srv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
		servers = append(servers, roleServer{"adapter", listeners.adapter, srv})
	}
	if err := cfg.configureAdmission(core, opts.Clock); err != nil {
		return err
	}

	var wg sync.WaitGroup
	if listeners.l1 != nil {
		servers = append(servers, roleServer{"l1", listeners.l1, l1Server(l1Handler)})
	}
	if listeners.gateway != nil {
		srv, connGW := setup.gatewayServer(cfg, core, ready)
		servers = append(servers, roleServer{"gateway", listeners.gateway, srv})
		wg.Go(func() {
			<-ctx.Done()
			connGW.Shutdown()
		})
	}
	setup.defs.watch(ctx, &wg, logger)
	cfg.startWorkers(ctx, &wg, core, proc)
	setup.startMaintenance(ctx, &wg, cfg, core, proc, provider)
	started.Store(true)
	logger.Info("yanshi serving", "roles", cfg.rolesFlag, "addr", cfg.addr, "auth", cfg.authMode, "process", proc, "workers", cfg.workers,
		"interactive_workers", cfg.interactiveWorkers, "storage", cfg.storageKind, "blob", cfg.blobKind, "live_endpoint", opts.LiveEndpoint)
	if listeners.adapter != nil {
		logger.Info("adapter serving", "addr", listeners.adapter.Addr().String())
	}
	err = serveRoles(ctx, stop, servers...)
	wg.Wait()
	return err
}
