// Command yanshi-kernel 是纯 L0 分布式 Agent 运行时内核二进制：
// 零业务规则、零内置 AgentDef/stdloop、零向量记忆与 pgvector 依赖、零控制台 UI。
// 外部业务通过 -targets 注册领域中立的执行目标（v2 Decider、Call PrepareURL 与安全上界），
// 并经标准 HTTP/WS/SSE/Outbox 与内核交互（ADR-0073、ADR-0079）。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"yanshi/internal/artifact"
	"yanshi/internal/artifact/fsblob"
	"yanshi/internal/artifact/s3blob"
	"yanshi/internal/auth"
	"yanshi/internal/channel"
	"yanshi/internal/clock"
	"yanshi/internal/commandconfig"
	"yanshi/internal/consent"
	"yanshi/internal/kernel"
	"yanshi/internal/lifecycle"
	"yanshi/internal/live"
	"yanshi/internal/node"
	"yanshi/internal/node/wsgateway"
	"yanshi/internal/outbox"
	"yanshi/internal/pg"
	"yanshi/internal/presence"
	"yanshi/internal/runtime"
	"yanshi/internal/sandbox"
	"yanshi/internal/target"
	"yanshi/internal/workqueue"
)

const devPGDSN = "postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = serveCmd(os.Args[2:])
	case "migrate":
		err = migrateCmd(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: yanshi-kernel <serve|migrate> [flags]")
}

func migrateCmd(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	dsn := fs.String("pg-dsn", commandconfig.EnvOr("YANSHI_PG_LISTEN_DSN", commandconfig.EnvOr("YANSHI_PG_DSN", devPGDSN)), "直连 PostgreSQL 地址（标准 PostgreSQL，无需 pgvector）")
	_ = fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pg.Open(ctx, *dsn, "")
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()
	pending, err := pg.PendingKernel(ctx, pool)
	if err != nil {
		return err
	}
	if err := pg.MigrateKernel(ctx, pool); err != nil {
		return err
	}
	fmt.Printf("applied %d kernel migration(s)\n", len(pending))
	return nil
}

func serveCmd(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", commandconfig.EnvOr("YANSHI_ADDR", "127.0.0.1:8080"), "HTTP/WS 监听地址")
	targetsDir := fs.String("targets", commandconfig.EnvOr("YANSHI_TARGETS", ""), "执行目标 YAML 目录（internal/target）")
	authMode := fs.String("auth", commandconfig.EnvOr("YANSHI_AUTH", "none"), "鉴权模式：none | jwt")
	authDir := fs.String("auth-dir", commandconfig.EnvOr("YANSHI_AUTH_DIR", ""), "业务线 JWT 鉴权配置目录")
	audience := fs.String("audience", commandconfig.EnvOr("YANSHI_AUDIENCE", "yanshi"), "JWT audience")
	storageKind := fs.String("storage", commandconfig.EnvOr("YANSHI_STORAGE", "memory"), "存储后端：memory | postgres")
	dsn := fs.String("pg-dsn", commandconfig.EnvOr("YANSHI_PG_DSN", devPGDSN), "PostgreSQL DSN")
	listenDSN := fs.String("pg-listen-dsn", os.Getenv("YANSHI_PG_LISTEN_DSN"), "直连 PostgreSQL LISTEN/迁移锁 DSN")
	migrate := fs.Bool("migrate", true, "postgres 启动时自动执行纯 L0 内核迁移")
	notifyShards := fs.Int("notify-shards", 1, "PostgreSQL NOTIFY 分片数")
	blobKind := fs.String("blobs", commandconfig.EnvOr("YANSHI_BLOBS", "memory"), "工件存储：memory | fs | s3")
	blobDir := fs.String("blob-dir", commandconfig.EnvOr("YANSHI_BLOB_DIR", "./data/blobs"), "fs 工件目录")
	s3Endpoint := fs.String("s3-endpoint", os.Getenv("YANSHI_S3_ENDPOINT"), "S3/MinIO 地址")
	s3Bucket := fs.String("s3-bucket", commandconfig.EnvOr("YANSHI_S3_BUCKET", "yanshi"), "S3 存储桶")
	s3SSL := fs.Bool("s3-ssl", false, "S3 使用 HTTPS")
	rolesRaw := fs.String("roles", commandconfig.EnvOr("YANSHI_ROLES", "gateway,worker,janitor,reconciler"), "启用的角色逗号列表")
	workers := fs.Int("workers", 4, "交互 Worker 并发数")
	bgWorkers := fs.Int("bg-workers", 2, "后台 Worker 并发数")
	sandboxTools := fs.Bool("sandbox-tools", false, "注册沙箱能力声明")
	_ = fs.Parse(args)

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var reg target.Registry
	if *targetsDir != "" {
		loaded, err := target.LoadDir(*targetsDir)
		if err != nil {
			return fmt.Errorf("load targets %q: %w", *targetsDir, err)
		}
		reg = loaded
	} else {
		empty, err := target.NewRegistry()
		if err != nil {
			return err
		}
		reg = empty
	}

	clk := clock.Real{}
	var verifier auth.Verifier = auth.Insecure{}
	var nodeAuth node.Authenticator = node.InsecureDevAuth{}
	var clientAccess *auth.ClientAccess
	var consentEnabled func(string, consent.Kind) bool
	var identityDomain func(string) (string, bool)
	var outboxTokens *outbox.TokenCodec

	switch *authMode {
	case "none":
	case "jwt":
		if *authDir == "" {
			return errors.New("-auth-dir is required when -auth jwt")
		}
		lines, err := auth.LoadDir(*authDir)
		if err != nil {
			return fmt.Errorf("load auth dir %q: %w", *authDir, err)
		}
		v, err := auth.NewJWT(*audience, clk, lines...)
		if err != nil {
			return fmt.Errorf("init jwt verifier: %w", err)
		}
		verifier = v
		nodeAuth = node.TokenAuth{Verifier: v}
		ca, err := auth.NewClientAccess(lines)
		if err != nil {
			return fmt.Errorf("init client access: %w", err)
		}
		clientAccess = ca
		consentEnabled = func(bl string, kind consent.Kind) bool {
			for _, line := range lines {
				if line.Name == bl {
					return slices.Contains(line.Consents, string(kind))
				}
			}
			return false
		}
		identityDomain = func(bl string) (string, bool) {
			for _, line := range lines {
				if line.Name == bl {
					return line.IdentityDomain, true
				}
			}
			return "", false
		}
	default:
		return fmt.Errorf("unknown auth %q (none | jwt)", *authMode)
	}

	var stores kernel.Stores
	var cleanup func()
	switch *storageKind {
	case "memory":
		stores = kernel.Memory(clk)
		cleanup = func() {}
	case "postgres":
		pool, err := pg.Open(ctx, *dsn, "")
		if err != nil {
			return fmt.Errorf("connect postgres: %w", err)
		}
		direct := pool
		if *listenDSN != "" {
			if direct, err = pg.OpenDirect(ctx, *listenDSN); err != nil {
				pool.Close()
				return fmt.Errorf("connect postgres (listen): %w", err)
			}
		}
		closeDB := func() {
			pool.Close()
			if direct != pool {
				direct.Close()
			}
		}
		if *migrate {
			if err := pg.MigrateKernel(ctx, direct); err != nil {
				closeDB()
				return fmt.Errorf("migrate kernel: %w", err)
			}
		} else {
			pending, err := pg.PendingKernel(ctx, direct)
			if err != nil {
				closeDB()
				return fmt.Errorf("check kernel migrations: %w", err)
			}
			if len(pending) > 0 {
				closeDB()
				return fmt.Errorf("missing kernel migrations %v: run yanshi-kernel migrate first", pending)
			}
		}
		n := pg.NewNotifier(direct, logger).WithShards(*notifyShards)
		nctx, ncancel := context.WithCancel(ctx)
		go n.Run(nctx)
		stores = kernel.Postgres(pool, n, clk)
		cleanup = func() { ncancel(); closeDB() }
	default:
		return fmt.Errorf("unknown storage %q (memory | postgres)", *storageKind)
	}
	defer cleanup()

	var blobs artifact.BlobStore
	switch *blobKind {
	case "memory":
		blobs = artifact.NewMemBlobs()
	case "fs":
		blobs = fsblob.Store{Dir: *blobDir}
	case "s3":
		s3, err := s3blob.New(ctx, s3blob.Config{
			Endpoint:  *s3Endpoint,
			Bucket:    *s3Bucket,
			UseSSL:    *s3SSL,
			AccessKey: commandconfig.EnvOr("YANSHI_S3_ACCESS_KEY", "yanshi"),
			SecretKey: commandconfig.EnvOr("YANSHI_S3_SECRET_KEY", "yanshi-dev-secret"),
		})
		if err != nil {
			return fmt.Errorf("connect s3: %w", err)
		}
		blobs = s3
	default:
		return fmt.Errorf("unknown blobs %q (memory | fs | s3)", *blobKind)
	}

	bus := live.NewMemBus()
	k := kernel.New(stores, kernel.Options{
		Clock:          clk,
		Targets:        reg,
		Auth:           verifier,
		ClientAccess:   clientAccess,
		OutboxTokens:   outboxTokens,
		Blobs:          blobs,
		NodeAuth:       nodeAuth,
		SandboxTools:   *sandboxTools,
		ConsentEnabled: consentEnabled,
		IdentityDomain: identityDomain,
		Live:           bus,
		LeaseTTL:       30 * time.Second,
		DrainTimeout:   10 * time.Second,
		Logger:         logger,
	})

	roles := make(map[string]bool)
	for _, r := range strings.Split(*rolesRaw, ",") {
		if r = strings.TrimSpace(r); r != "" {
			roles[r] = true
		}
	}

	var wg sync.WaitGroup
	if roles["worker"] {
		for i := range *workers {
			w := runtime.New(k.WorkerConfig(fmt.Sprintf("kernel-w-%d", i), workqueue.Pool{MinPriority: workqueue.Interactive}, nil))
			wg.Add(1)
			go func() {
				defer wg.Done()
				w.Run(ctx)
			}()
		}
		for i := range *bgWorkers {
			w := runtime.New(k.WorkerConfig(fmt.Sprintf("kernel-bg-%d", i), workqueue.Pool{}, nil))
			wg.Add(1)
			go func() {
				defer wg.Done()
				w.Run(ctx)
			}()
		}
	}
	if roles["janitor"] {
		var sbxProvider sandbox.Provider
		j := k.Janitor("kernel-janitor", sbxProvider, map[string]lifecycle.Retention{}, 30*24*time.Hour)
		wg.Add(1)
		go func() {
			defer wg.Done()
			j.Run(ctx)
		}()
	}
	if roles["reconciler"] {
		wg.Add(1)
		go func() {
			defer wg.Done()
			k.RunReconciler(ctx, time.Second, 16)
		}()
	}

	var srv *http.Server
	if roles["gateway"] {
		mux := http.NewServeMux()
		mux.Handle("/", k.HTTPServer().Handler())
		mux.Handle("/metrics", promhttp.Handler())
		connGW := &wsgateway.Gateway{
			Hub:    k.Hub,
			Logger: logger,
			Channel: &channel.Handler{
				Service:      k.Service,
				Live:         bus,
				Feeds:        k.Calls.Feed.Hub,
				Presence:     &presence.Service{Store: k.Stores.Presence, Deletions: k.Stores.Deletions, Clock: clk},
				Push:         k.Stores.Push,
				Calls:        k.Calls,
				Clock:        clk,
				Logger:       logger,
				ClientAccess: clientAccess,
			},
		}
		mux.Handle("/v1/connect", connGW)
		mux.Handle("/v1/nodes/connect", connGW)
		srv = &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
		wg.Add(1)
		go func() {
			defer wg.Done()
			logger.Info("yanshi-kernel listening", "addr", *addr, "storage", *storageKind)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("http server failed", "err", err)
			}
		}()
	}

	<-ctx.Done()
	if srv != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = srv.Shutdown(shutCtx)
		cancel()
	}
	wg.Wait()
	return nil
}
