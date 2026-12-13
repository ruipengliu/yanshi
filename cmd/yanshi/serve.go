package main

import (
	"cmp"
	"context"
	"crypto/subtle"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"yanshi/internal/commandconfig"

	"github.com/jackc/pgx/v5/pgxpool"

	v1 "yanshi/gen/yanshi/v1"
	adaptera2a "yanshi/internal/adapter/a2a"
	adaptermcp "yanshi/internal/adapter/mcp"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/bridge"
	l1capture "yanshi/internal/agent/capture"
	"yanshi/internal/agent/oneshot"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/agentview"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/artifact/fsblob"
	"yanshi/internal/artifact/s3blob"
	"yanshi/internal/auth"
	"yanshi/internal/capability"
	"yanshi/internal/channel"
	"yanshi/internal/clock"
	"yanshi/internal/decision"
	"yanshi/internal/eventlog"
	"yanshi/internal/extloop"
	"yanshi/internal/faults"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/live"
	"yanshi/internal/live/peer"
	"yanshi/internal/mcpcap"
	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/model/echo"
	"yanshi/internal/model/openaicompat"
	"yanshi/internal/moderation"
	"yanshi/internal/node"
	"yanshi/internal/node/wsgateway"
	"yanshi/internal/notify"
	"yanshi/internal/outbox"
	"yanshi/internal/pg"
	"yanshi/internal/presence"
	"yanshi/internal/realtime/volc"
	"yanshi/internal/runtime"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/sandbox"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/speech"
	"yanshi/internal/tracing"
	"yanshi/internal/webui"
	"yanshi/internal/workqueue"
	"yanshi/sdk/go/orchestrator"
)

// devPGDSN 对应 docker-compose.yml 中的开发数据库。
const devPGDSN = "postgres://yanshi:yanshi@127.0.0.1:54329/yanshi?sslmode=disable"

const devSessionKeySecret = "yanshi-dev-session-key-secret-v1"

// storage 是 serve 打开的存储及其运行状态（就绪检查用）。
type storage struct {
	shardConnections []*shardConnection
	routingDigest    string
	app.Stores
	// pool 与 notifier 只在 PostgreSQL 存储时非 nil。
	pool     *pgxpool.Pool
	notifier *pg.Notifier
}

// openStorage 按 kind 创建存储。postgres 模式下多个 serve 进程可共享同一数据库水平扩展。
// listenDSN 非空时，LISTEN 与迁移锁经它直连（SQL 走 dsn，可以是 PgBouncer 的事务池：事务池不保留会话状态，
// LISTEN 与会话级 advisory lock 在其上不可用）。notifyShards 是 PostgreSQL 通知的分片数（ADR-0028），
// 所有进程须一致。migrate 为 false 时不执行迁移，只检查迁移都已应用（生产中由独立的 yanshi migrate 任务执行）。
func openStorage(ctx context.Context, kind, dsn, listenDSN string, notifyShards int, migrate bool, clk clock.Clock, logger *slog.Logger) (*storage, func(), error) {
	switch kind {
	case "memory":
		return &storage{Stores: app.Memory(clk)}, func() {}, nil
	case "postgres":
		pool, err := pg.Open(ctx, dsn, "")
		if err != nil {
			return nil, nil, fmt.Errorf("connect postgres: %w", err)
		}
		direct := pool
		if listenDSN != "" {
			if direct, err = pg.OpenDirect(ctx, listenDSN); err != nil {
				pool.Close()
				return nil, nil, fmt.Errorf("connect postgres (listen): %w", err)
			}
		}
		closeAll := func() {
			pool.Close()
			if direct != pool {
				direct.Close()
			}
		}
		if err := migrateOrCheck(ctx, direct, migrate); err != nil {
			closeAll()
			return nil, nil, err
		}
		unregisterPool := metrics.RegisterPool(func() (int32, int32, int32, int64, int64, time.Duration) {
			s := pool.Stat()
			return s.AcquiredConns(), s.TotalConns(), s.MaxConns(), s.AcquireCount(), s.EmptyAcquireCount(), s.AcquireDuration()
		})
		n := pg.NewNotifier(direct, logger).WithShards(notifyShards)
		nctx, cancel := context.WithCancel(ctx)
		go n.Run(nctx)
		return &storage{Stores: app.Postgres(pool, n, clk), pool: pool, notifier: n}, func() { cancel(); unregisterPool(); closeAll() }, nil
	}
	return nil, nil, fmt.Errorf("unknown storage %q (memory | postgres)", kind)
}

// migrateOrCheck 在开发时直接迁移；生产中迁移由独立任务完成，这里只确认没有遗漏：版本不一致的进程不应启动。
func migrateOrCheck(ctx context.Context, pool *pgxpool.Pool, migrate bool) error {
	if migrate {
		if err := pg.Migrate(ctx, pool); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		return nil
	}
	pending, err := pg.Pending(ctx, pool)
	if err != nil {
		return fmt.Errorf("check migrations: %w", err)
	}
	if len(pending) > 0 {
		return fmt.Errorf("database is missing migrations %v: run yanshi migrate first", pending)
	}
	return nil
}

// migrateCmd 应用 PostgreSQL 迁移后退出。多个进程同时启动时由迁移锁串行化；生产部署中作为发布前的独立任务运行，
// 使大表上的迁移（如 CREATE INDEX CONCURRENTLY，pg.NoTransaction）不必在每个 serve 进程启动时执行。
func migrateCmd(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	shards := fs.String("shards", os.Getenv("YANSHI_SHARDS"), "分片部署配置 JSON")
	// 迁移持会话级 advisory lock，须直连：优先取直连地址（YANSHI_PG_LISTEN_DSN），而不是可能经事务池的 YANSHI_PG_DSN。
	dsn := fs.String("pg-dsn", commandconfig.EnvOr("YANSHI_PG_LISTEN_DSN", commandconfig.EnvOr("YANSHI_PG_DSN", devPGDSN)), "直连 PostgreSQL 的地址（不能经 PgBouncer 事务池）")
	_ = fs.Parse(args)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *shards != "" {
		return migrateShards(ctx, *shards)
	}
	pool, err := pg.Open(ctx, *dsn, "")
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()
	pending, err := pg.Pending(ctx, pool)
	if err != nil {
		return err
	}
	if err := pg.Migrate(ctx, pool); err != nil {
		return err
	}
	fmt.Printf("applied %d migration(s)\n", len(pending))
	return nil
}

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
	if roles["l1"] && len(roles) == 1 {
		logger, err := serveLogger(os.Stderr, cfg.logFormat)
		if err != nil {
			return err
		}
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
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return runL1(ctx, listenL1, mux)
	}
	providers, err := commandconfig.LoadProviders(cfg.providersPath)
	if err != nil {
		return err
	}
	modelLimits, err := commandconfig.ConfigureModelLimits(cfg.modelLimits, cfg.minBackgroundSet)
	if err != nil {
		return err
	}
	providerLimits, err := providers.ModelLimits(modelLimits, cfg.minBackgroundSet, cfg.modelLimitSpecs)
	if err != nil {
		return err
	}

	logger, err := serveLogger(os.Stderr, cfg.logFormat)
	if err != nil {
		return err
	}
	var tracer *tracing.Tracer
	if cfg.trace {
		tracer = tracing.New(logger)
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
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		a2a, closeA2A, err := configureA2A(ctx, cfg.a2aConfig, adapterToken, logger)
		if err != nil {
			return err
		}
		defer closeA2A()
		shutdown, err := startAdapter(listenAdapter, adapterToken, a2a, logger)
		if err != nil {
			return err
		}
		defer shutdown()
		<-ctx.Done()
		return nil
	}
	var sessionKeySecret []byte
	var outboxTokens *outbox.TokenCodec
	if roles["gateway"] {
		outboxTokens, err = loadOutboxTokens(cfg.outboxTokenFile)
		if err != nil {
			return err
		}
		sessionKeySecret = []byte(os.Getenv("YANSHI_SESSION_KEY_SECRET"))
		if cfg.sessionKeySecretFile != "" {
			sessionKeySecret, err = os.ReadFile(cfg.sessionKeySecretFile)
			if err != nil {
				return fmt.Errorf("read session key secret file: %w", err)
			}
		}
		if (len(sessionKeySecret) != 0 || cfg.sessionKeySecretFile != "") && len(sessionKeySecret) < 32 {
			return fmt.Errorf("session key secret must contain at least 32 bytes")
		}
		// SDK 每次创建都带幂等键：网关缺少密钥时创建会全部失败，所以启动时就拒绝，而不是运行时才暴露。
		// -auth none 只用于开发且信任自报身份，各进程取同一个固定值，拆分角色的本地部署也一致。
		if len(sessionKeySecret) == 0 {
			if cfg.authMode != "none" {
				return fmt.Errorf("gateway requires YANSHI_SESSION_KEY_SECRET or -session-key-secret-file (ADR-0059)")
			}
			sessionKeySecret = []byte(devSessionKeySecret)
			logger.Warn("using a development session key secret; set YANSHI_SESSION_KEY_SECRET for production")
		}
	}
	agents, agentFiles, err := agentdef.LoadDirs(strings.Split(cfg.agentDirs, ","))
	if err != nil {
		return fmt.Errorf("load agents: %w", err)
	}
	// 发布配置（ADR-0020）：启动时必须合法；运行中定期重新加载，回滚无需重启。
	rel, releasesLoaded, err := agentFiles.Load()
	if err != nil {
		return fmt.Errorf("load releases: %w", err)
	}
	agents.SetReleases(rel)
	if cfg.benchUnreserved && (os.Getenv("YANSHI_BENCH_TTFT") != "1" || cfg.storageKind != "memory") {
		return fmt.Errorf("bench-oneshot-unreserved requires YANSHI_BENCH_TTFT=1 and memory storage")
	}
	shotDirs := strings.Split(cfg.oneshotDirs, ",")
	if len(shotDirs) == 1 {
		info, statErr := os.Stat(shotDirs[0])
		switch {
		case errors.Is(statErr, os.ErrNotExist):
			shotDirs = nil
		case statErr != nil:
			return statErr
		case !info.IsDir():
			return fmt.Errorf("oneshots path must be a directory")
		}
	}
	shots, shotFiles, err := oneshot.LoadDirs(shotDirs)
	if err != nil {
		return fmt.Errorf("load oneshots: %w", err)
	}
	shotDefs := shots.All()
	if len(shotDefs) > 0 {
		// 没有声明时不装配单次调用，也不让未使用的限额阻止 Run 服务启动。
		providerMax := modelLimits.MaxConcurrency
		if cfg.benchUnreserved {
			// 对照只放开启动处的保留量校验；Service 的三层上限与 Guard 优先级照常执行。
			for _, def := range shotDefs {
				if !strings.HasPrefix(def.Model, "bench/") {
					return fmt.Errorf("bench-oneshot-unreserved only accepts bench models")
				}
			}
			providerMax = 0
		}
		if err := oneshot.ValidateLimits(cfg.oneshotMax, providerMax, cfg.oneshotWait, cfg.oneshotDeadline); err != nil {
			return err
		}
	}
	var shotsLoaded [][]byte
	if len(shotDefs) > 0 || len(shotDirs) > 1 {
		releases, loaded, err := shotFiles.Load()
		if err != nil {
			return fmt.Errorf("load oneshot releases: %w", err)
		}
		shots.SetReleases(releases)
		shotsLoaded = loaded
	}
	if len(shotDefs) == 0 {
		shots = nil
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var l1Handler http.Handler
	if listenL1 != "" {
		l1Handler, err = l1Mux(agents, cfg.kernelURL, cfg.bridgeURL, l1Token, logger)
		if err != nil {
			return err
		}
	}
	clk := clock.Real{}
	verifier, nodeAuth, lines, err := authenticator(cfg.authMode, cfg.addr, cfg.blDir, cfg.audience, cfg.insecureRemote, clk)
	if err != nil {
		return err
	}
	var kernelKeys *auth.KernelKeyring
	if (roles["gateway"] || roles["worker"]) && (cfg.kernelStepKeys != "" || cfg.kernelApprovalKeys != "") {
		kernelKeys, err = loadExecutionKeys(cfg.kernelStepKeys, cfg.kernelApprovalKeys, roles["gateway"], clk)
		if err != nil {
			return err
		}
	}
	var definitionAccess app.DefinitionAccess
	var clientAccess *auth.ClientAccess
	if cfg.authMode == "jwt" {
		access, err := auth.NewDefinitionAccess(lines)
		if err != nil {
			return err
		}
		definitionAccess = access
		clientAccess, err = auth.NewClientAccess(lines)
		if err != nil {
			return err
		}
	}
	if cfg.authMode == "none" && !loopback(cfg.addr) {
		logger.Warn("-auth none on a non-loopback address (-insecure-remote): anyone on this network can act as any user; debugging only", "addr", cfg.addr)
	}
	loopServers, err := extloop.LoadDir(cfg.loopsDir)
	if err != nil {
		return fmt.Errorf("load loops: %w", err)
	}
	if err := checkLoopAgents(lines, agents, loopServers, logger); err != nil {
		return fmt.Errorf("loops: %w", err)
	}
	if roles["gateway"] || roles["worker"] {
		stepKeys := kernelKeys
		if !kernelKeys.HasStepKeys() {
			stepKeys = nil
		}
		if err := checkV2LoopStepKeys(agents, loopServers, stepKeys, cfg.authMode, logger); err != nil {
			return fmt.Errorf("loops: %w", err)
		}
	}
	// 端点的调用与 Run 的交互调用同类准入，合计上限须给内置循环留出名额。
	if len(loopServers) > 0 && (cfg.loopModelMax <= 0 || (modelLimits.MaxConcurrency > 0 && cfg.loopModelMax >= modelLimits.MaxConcurrency)) {
		return errors.New("-loop-model-concurrency must be positive and below -model-concurrency")
	}
	prices, limits, err := loadPricing(cfg.pricing, lines, agents, loopServers, logger, providers, cfg.injectionCheck, shots)
	if err != nil {
		return err
	}
	moderator, err := moderatorFor(cfg.moderationKind, cfg.moderationURL, cfg.moderationTerms, cfg.moderationTimeout, logger)
	if err != nil {
		return err
	}
	var injector *faults.Injector
	if cfg.faultsOn {
		injector = &faults.Injector{}
		logger.Warn("fault injection enabled (-faults): debug deployments only")
	}
	gw := providers.Gateway(logger, modelLimits, providerLimits, injector)
	injection, err := injectionDecider(cfg.injectionCheck, gw, clk)
	if err != nil {
		return err
	}
	var b *storage
	var closeStorage func()
	if cfg.shards != "" {
		b, closeStorage, err = openShards(ctx, cfg.shards, cfg.notifyShards, cfg.migrate, clk, logger)
	} else {
		b, closeStorage, err = openStorage(ctx, cfg.storageKind, cfg.dsn, cfg.listenDSN, cfg.notifyShards, cfg.migrate, clk, logger)
	}
	if err != nil {
		return err
	}
	defer closeStorage()
	meter, quotas := b.metering(prices, limits, logger)
	ready := &readiness{st: b, roles: roles}
	var blobs artifact.BlobStore
	switch cfg.blobKind {
	case "fs":
		blobs = fsblob.Store{Dir: cfg.blobDir}
	case "s3":
		s3, err := s3blob.New(ctx, s3blob.Config{
			Endpoint: cfg.s3Endpoint, Bucket: cfg.s3Bucket, UseSSL: cfg.s3SSL,
			AccessKey: commandconfig.EnvOr("YANSHI_S3_ACCESS_KEY", "yanshi"), SecretKey: commandconfig.EnvOr("YANSHI_S3_SECRET_KEY", "yanshi-dev-secret"),
		})
		if err != nil {
			return fmt.Errorf("connect s3: %w", err)
		}
		blobs = s3
	}
	// 进程 ID 使 Worker 与控制器的 ID 在多进程部署中唯一，日志中的 worker_id 可以对应到进程。
	proc := ids.Random()()[:8]
	var bus live.Bus = live.NewMemBusWithDeletions(ctx, b.Deletions)
	var liveEndpoint string
	if cfg.peerAddr == "" && cfg.storageKind == "postgres" {
		cfg.peerAddr = "127.0.0.1:0"
	}
	if cfg.peerAddr != "" && cfg.peerAddr != "off" {
		var stopPeer func()
		bus, liveEndpoint, stopPeer, err = startPeer(cfg.peerAddr, cfg.peerAdvertise, bus.(*live.MemBus), b.Log, ready, logger)
		if err != nil {
			return err
		}
		defer stopPeer()
	}
	opts := app.Options{
		EntryARollout: cfg.entryARollout, UnifiedText: cfg.textRollout, UnifiedRead: cfg.readRollout,
		Clock: clk, Agents: agents, Model: gw, Blobs: blobs, NodeAuth: nodeAuth,
		MCP:              mcpSource,
		DefinitionAccess: definitionAccess,
		SessionKeySecret: sessionKeySecret,
		KernelKeys:       kernelKeys,
		Oneshots:         shots, OneshotMax: cfg.oneshotMax, OneshotWait: cfg.oneshotWait, OneshotDeadline: cfg.oneshotDeadline,
		OperationAuth: verifier,
		SandboxTools:  cfg.sbx.Enabled(), DefaultTimeout: 30 * time.Minute, NodeCacheTTL: 10 * time.Second,
		BackgroundGrace: cfg.backgroundGrace, BackgroundTimeout: cfg.backgroundTimeout,
		Moderator: moderator, Injector: injector, InjectionCheck: injection, Meter: meter, Quotas: quotas,
		// 提醒（ADR-0024）：推送通道目前是日志桩。
		Pusher:        notify.LogPusher{Logger: logger},
		HealthAllowed: healthAllowed(cfg.authMode, lines),
		// -auth none 没有业务线服务端来登记同意，视为所有 EndUser 都已同意（ADR-0022第 4 条）。
		HealthEveryone: cfg.authMode == "none",
		IdentityDomain: identityDomain(cfg.authMode, lines),
		Live:           bus, LiveEndpoint: liveEndpoint, LeaseTTL: cfg.leaseTTL, DrainTimeout: cfg.drainTimeout, Logger: logger,
		Tracer: tracer,
	}
	configureLineLimits(&opts, lines)
	if cfg.embedModel != "" {
		opts.Embedder, opts.EmbedModel = gw, cfg.embedModel
	}
	if roles["gateway"] {
		opts.Speech, opts.Realtime = speechProvider(logger), commandconfig.RealtimeGateway(logger)
		opts.ASRModel, opts.TTSModel = "volc/asr-flash", "volc/seed-tts-2.0"
	}
	if len(loopServers) > 0 {
		opts.LoopModelMax = cfg.loopModelMax
		opts.Loops = extloop.NewRegistry(loopServers, nil)
		for _, s := range loopServers {
			logger.Info("loop registered", "name", s.Name, "business_line", s.BusinessLine, "protocol", s.Protocol, "url", s.URL)
		}
	}
	core := app.NewCore(b.Stores, opts)
	svc, hub, arts, mems, dir := core.Service, core.Hub, core.Artifacts, core.Memory, b.Dir
	if mcpConn != nil {
		mcpConn.Artifacts, mcpConn.Log = arts, b.Stores.Log
		defer mcpConn.Close()
	}
	if cfg.a2aConfig != "" {
		listenAdapter = cmp.Or(listenAdapter, defaultAdapterAddr)
	}
	if listenAdapter != "" {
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
		stopAdapter, err := startAdapter(listenAdapter, adapterToken, handler, logger)
		if err != nil {
			return err
		}
		defer stopAdapter()
	}
	// 经 HTTP 的输入注明最近在前台使用的设备（设备歧义消解，ADR-0030）；经 Connection 的由网关注明。
	svc.RecentDevice = (&notify.RecentDevices{Registry: b.Push, TTL: 30 * time.Second, Clock: clk}).Label

	if cfg.admissionMaxWait > 0 {
		st, ok := b.Queue.(workqueue.Stats)
		if !ok {
			return fmt.Errorf("-admission-max-wait: the %s work queue does not report its backlog", cfg.storageKind)
		}
		if cfg.admissionResumeWait <= 0 {
			cfg.admissionResumeWait = cfg.admissionMaxWait / 2
		}
		svc.Admission = &service.QueueAdmission{Stats: st, MaxWait: cfg.admissionMaxWait, ResumeWait: cfg.admissionResumeWait, Clock: clk}
	}

	var wg sync.WaitGroup
	if shots != nil {
		wg.Go(func() { shotFiles.Watch(ctx, shotsLoaded, 10*time.Second, logger, shots.SetReleases) })
	}
	wg.Go(func() { agentFiles.Watch(ctx, releasesLoaded, 10*time.Second, logger, agents.SetReleases) })
	// 本进程同一池的 Worker 共享空闲门控：空闲时只有一个 Worker 轮询队列，入队信号到达时立即认领。
	// 交互 Worker 与其余 Worker 各用一个门控（workqueue.Fanout）。
	idle, interactiveIdle := &workqueue.IdleGate{}, &workqueue.IdleGate{}
	if s, ok := b.Queue.(workqueue.Signaler); ok {
		ready := workqueue.Fanout(ctx, s.Ready(), 2)
		idle.Ready, interactiveIdle.Ready = ready[0], ready[1]
	}
	for i := range cfg.workers {
		// 前 interactiveWorkers 个只认领交互工作：长任务移交给其余 Worker（ADR-0029）。
		pool, gate := workqueue.Pool{BusinessLines: cfg.workerLines}, idle
		if i < cfg.interactiveWorkers {
			pool.MinPriority, gate = workqueue.Interactive, interactiveIdle
		}
		wcfg := core.WorkerConfig(fmt.Sprintf("%s-worker-%d", proc, i), pool, gate)
		wcfg.ExecutionBackoff = 100 * time.Millisecond
		w := runtime.New(wcfg)
		wg.Go(func() { w.Run(ctx) })
	}
	if roles["worker"] && core.Stores.Effects != nil {
		wg.Go(func() { core.RunReconciler(ctx, time.Second, 16) })
	}

	// 只有执行沙箱调用（sandbox）与销毁工作区（janitor）的角色需要 Provider：其余角色只登记沙箱工具，
	// 不持有沙箱的权限（ADR-0008；K8s 下只有这两个角色绑定沙箱命名空间的 ServiceAccount）。
	var provider sandbox.Provider
	if cfg.sbx.Enabled() && (roles["sandbox"] || roles["janitor"]) {
		if provider, err = cfg.sbx.Provider(ctx, blobs); err != nil {
			return fmt.Errorf("sandbox: %w", err)
		}
	}
	if provider != nil {
		sbxIdle := &workqueue.IdleGate{}
		if s, ok := b.SandboxQueue.(workqueue.Signaler); ok {
			sbxIdle.Ready = s.Ready()
		}
		if !roles["sandbox"] {
			cfg.controllers = 0 // 沙箱工具仍然登记：Worker 把调用派发到沙箱队列，由其他进程的控制器执行
		}
		for i := range cfg.controllers {
			c := core.ControllerConfig(fmt.Sprintf("%s-sandbox-%d", proc, i), provider, sbxIdle)
			wg.Go(func() { c.Run(ctx) })
		}
		logger.Info("sandbox enabled", cfg.sbx.Describe()...)
	}

	// Janitor 回收已关闭与已删除 Session 的资源，并执行各业务线的保留策略（ADR-0015）。
	if roles["janitor"] {
		retention := map[string]lifecycle.Retention{}
		for _, bl := range lines {
			retention[bl.Name] = bl.Retention
		}
		jan := core.Janitor(proc+"-janitor", provider, retention, cfg.usageRetention)
		wg.Go(func() { jan.Run(ctx) })
	}

	mux := http.NewServeMux()
	// 本进程同一 Session 的事件流（SSE、Connection 订阅、Call）共用一个读者。
	feeds := core.Calls.Feed.Hub
	core.Calls.PlaybackGrace = cfg.callPlaybackGrace
	connGW := &wsgateway.Gateway{Hub: hub, Channel: &channel.Handler{Service: svc, Live: bus, Feeds: feeds,
		Presence: &presence.Service{Store: b.Presence, Deletions: b.Deletions, Clock: clk}, Push: b.Push, Calls: core.Calls, Clock: clk, Logger: logger, ClientAccess: clientAccess}, Logger: logger}
	// 同一条连接兼任 Node 与会话客户端（ADR-0024）；/v1/nodes/connect 是早期路径，保留兼容。
	mux.Handle("/v1/connect", connGW)
	mux.Handle("/v1/nodes/connect", connGW)
	// 调试控制台（开发与演示，docs/guides/console.md）；/call 重定向到 /console。
	mux.Handle("/call", webui.Handler())
	mux.Handle("/console", webui.Handler())
	mux.Handle("/console/", webui.Handler())
	mux.Handle("/sdk/yanshi.js", webui.Handler())
	mux.Handle("GET /readyz", ready)
	api := &httpapi.Server{Auth: verifier, ClientAccess: clientAccess, Service: svc, Outbox: core.Stores.Outbox, OutboxTokens: outboxTokens, Oneshots: core.Oneshots, Live: bus, Nodes: dir, Artifacts: arts, Memory: mems, Usage: b.Usage, Feeds: feeds, Faults: injector,
		Speech: core.Speech, Logger: logger,
		ExecutionNegotiation: bridge.StandardProfile(bridge.TierL0Mediated).HTTPHandler(),
		ExecutionOptions:     core.ExecutionOptions}
	if core.LoopModels != nil {
		api.LoopModels = core.LoopModels
	}
	if kernelKeys != nil {
		api.KernelJWKS = kernelKeys.JWKSHandler()
		api.ModelEndpoint = core.LoopModels
	}
	mux.Handle("/", api.Handler())
	srv := &http.Server{
		Addr:              cfg.addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	l1Errors := make(chan error, 1)
	if l1Handler != nil {
		go func() {
			err := runL1(ctx, listenL1, l1Handler)
			l1Errors <- err
			stop()
		}()
	}
	logger.Info("yanshi serving", "roles", cfg.rolesFlag, "addr", cfg.addr, "auth", cfg.authMode, "process", proc, "workers", cfg.workers,
		"interactive_workers", cfg.interactiveWorkers, "storage", cfg.storageKind, "blob", cfg.blobKind, "live_endpoint", liveEndpoint)
	if roles["gateway"] {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	} else {
		<-ctx.Done() // 没有对外接口：存活与就绪检查在内部地址（-peer-addr）上
	}
	wg.Wait()
	if l1Handler != nil {
		return <-l1Errors
	}
	return nil
}

func configureMCPAccess(roles map[string]bool, dir, adapterURL, token string, client *http.Client, logger *slog.Logger) (capability.MCPSource, *mcpcap.Connector, error) {
	if roles["adapter"] {
		servers, err := mcpcap.LoadDir(dir)
		if err != nil {
			return nil, nil, fmt.Errorf("load MCP servers: %w", err)
		}
		for _, s := range servers {
			logger.Info("MCP server registered", "name", s.Name, "business_line", s.BusinessLine)
		}
		conn := &mcpcap.Connector{Servers: servers, PageOptions: l1capture.MCPPageOptions, Logger: logger}
		if roles["worker"] && len(servers) > 0 {
			return conn, conn, nil
		}
		return nil, conn, nil
	}
	if !roles["worker"] {
		return nil, nil, nil
	}
	if adapterURL != "" {
		remote, err := adaptermcp.NewRemoteSource(adapterURL, token, client)
		if err != nil {
			return nil, nil, fmt.Errorf("-adapter-url: %w", err)
		}
		return remote, nil, nil
	}
	// 分离部署时，Worker 只检查是否存在登记文件，避免读取或展开任何外部请求头。
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, nil, fmt.Errorf("check MCP registrations: %w", err)
	}
	if len(files) > 0 {
		return nil, nil, errors.New("worker role without adapter role cannot connect directly to MCP servers or hold external MCP credentials; run adapter role or set -adapter-url")
	}
	return nil, nil, nil
}

const defaultAdapterAddr = "127.0.0.1:8081"

func adapterListenAddr(roles map[string]bool, addr, token string) (string, error) {
	if !roles["adapter"] {
		if addr != "" {
			return "", errors.New("-adapter-addr requires adapter role")
		}
		return "", nil
	}
	if addr == "" && !roles["worker"] {
		addr = defaultAdapterAddr
	}
	if addr != "" && !loopback(addr) && token == "" {
		return "", errors.New("non-loopback -adapter-addr requires YANSHI_ADAPTER_TOKEN")
	}
	return addr, nil
}

func serveAdapterMux(connector *mcpcap.Connector, token string) http.Handler {
	return adaptermcp.Handler{
		Source: connector, Token: token,
		RestoreContext: func(inv *capability.Invocation, seq uint64, maxToolResult int) {
			if seq != 0 {
				inv.State = &session.State{Seq: seq}
			}
			if maxToolResult != 0 {
				inv.Agent = &agentview.Definition{Context: agentview.Context{MaxToolResult: maxToolResult}}
			}
		},
	}
}

func startAdapter(addr, token string, handler http.Handler, logger *slog.Logger) (func(), error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("adapter listen: %w", err)
	}
	if token == "" && !loopback(ln.Addr().String()) {
		_ = ln.Close()
		return nil, errors.New("non-loopback -adapter-addr requires YANSHI_ADAPTER_TOKEN")
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			logger.Error("adapter server stopped", "err", err)
		}
	}()
	logger.Info("adapter serving", "addr", ln.Addr().String())
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			_ = srv.Close()
		}
	}, nil
}

// startPeer 在内部地址上提供本进程的实时增量，并返回跨进程的 live.Bus 与本进程的地址（ADR-0013）。
// 令牌取自 YANSHI_PEER_TOKEN；内部地址不应对外暴露。
// 内部地址同时提供存活（/healthz）与就绪（/readyz）检查：没有 gateway 角色的进程只有这个地址。
func startPeer(addr, advertise string, local *live.MemBus, log eventlog.Log, ready http.Handler, logger *slog.Logger) (live.Bus, string, func(), error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, "", nil, fmt.Errorf("peer listen: %w", err)
	}
	if advertise == "" {
		host, _, _ := net.SplitHostPort(ln.Addr().String())
		if ip := net.ParseIP(host); ip == nil || ip.IsUnspecified() {
			ln.Close()
			return nil, "", nil, fmt.Errorf("peer-addr %s listens on all interfaces; set -peer-advertise", addr)
		}
		advertise = "http://" + ln.Addr().String()
	}
	token := os.Getenv("YANSHI_PEER_TOKEN")
	mux := http.NewServeMux()
	mux.Handle(peer.Path, peer.Handler{Local: local, Token: token})
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("GET /readyz", ready)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			logger.Error("peer server stopped", "err", err)
		}
	}()
	bus := &peer.Bus{Local: local, Log: log, Self: advertise, Token: token, Logger: logger}
	return bus, advertise, func() { _ = srv.Close() }, nil
}

// authenticator 按 -auth 构造 API 与 Node 接入的鉴权（docs/guides/api.md）。
// none 信任自报身份，只允许监听回环地址：误部署到网络上时直接启动失败，而不是不设防地运行。
// 同时返回业务线配置，供保留策略使用（auth=none 时没有业务线配置，不执行保留策略）。
// insecureRemote 为 true 时 -auth none 也可以监听非回环地址（局域网调试，调用方须打印警告）。
func authenticator(mode, addr, dir, audience string, insecureRemote bool, clk clock.Clock) (auth.Verifier, node.Authenticator, []auth.BusinessLine, error) {
	switch mode {
	case "none":
		if !loopback(addr) && !insecureRemote {
			return nil, nil, nil, fmt.Errorf("-auth none only allows a loopback -addr (got %s); use -auth jwt, or -insecure-remote for a trusted LAN while debugging", addr)
		}
		return auth.Insecure{}, node.InsecureDevAuth{}, nil, nil
	case "jwt":
		lines, err := auth.LoadDir(dir)
		if err != nil {
			return nil, nil, nil, err
		}
		if len(lines) == 0 {
			return nil, nil, nil, fmt.Errorf("no business lines in %s; run yanshi keygen for a dev key", dir)
		}
		v, err := auth.NewJWT(audience, clk, lines...)
		if err != nil {
			return nil, nil, nil, err
		}
		return v, node.TokenAuth{Verifier: v}, lines, nil
	}
	return nil, nil, nil, fmt.Errorf("unknown auth %q (none | jwt)", mode)
}

func loopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// moderatorFor 按配置顺序组装审核链。仅在超时或出错时切换，明确拒绝不可绕过。
// 各提供商须独立且审核标准等价，生产链路不得以 mock 兜底（ADR-0021）。
func moderatorFor(kinds, endpointURL, termsPath string, timeout time.Duration, logger *slog.Logger) (moderation.Moderator, error) {
	names := strings.Split(kinds, ",")
	if len(names) == 1 {
		return moderatorOf(names[0], endpointURL, termsPath, timeout, logger)
	}
	f := moderation.Failover{Names: names, Timeout: timeout}
	for _, k := range names {
		if k == "none" {
			return nil, fmt.Errorf("-moderation %s: none cannot be part of a failover chain", kinds)
		}
		m, err := moderatorOf(k, endpointURL, termsPath, timeout, logger)
		if err != nil {
			return nil, err
		}
		f.Providers = append(f.Providers, m)
	}
	logger.Info("content moderation failover", "providers", names, "timeout", timeout)
	return f, nil
}

func moderatorOf(kind, endpointURL, termsPath string, timeout time.Duration, logger *slog.Logger) (moderation.Moderator, error) {
	switch kind {
	case "none":
		logger.Warn("content moderation is disabled (-moderation none): not allowed in production")
		return nil, nil
	case "mock":
		m := moderation.Mock{Terms: moderation.MockTerms}
		if termsPath != "" {
			terms, err := moderation.LoadTerms(termsPath)
			if err != nil {
				return nil, fmt.Errorf("load moderation terms: %w", err)
			}
			m.Terms = terms
		}
		metrics.ModerationMock.Set(1)
		logger.Warn("content moderation uses the MOCK provider (keyword list): replace it with a real provider before launch", "terms", len(m.Terms))
		return m, nil
	case "http":
		u, err := url.Parse(endpointURL)
		if err != nil || endpointURL == "" || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, errors.New("-moderation http requires an http(s) -moderation-url or YANSHI_MODERATION_URL")
		}
		var headers map[string]string
		if tok := os.Getenv("YANSHI_MODERATION_TOKEN"); tok != "" {
			headers = map[string]string{"Authorization": "Bearer " + tok}
		}
		logger.Info("content moderation uses HTTP webhook", "timeout", timeout)
		return moderation.HTTP{URL: endpointURL, Headers: headers, Timeout: timeout}, nil
	}
	return nil, fmt.Errorf("unknown moderation provider %q (mock | http | none)", kind)
}

// decision.InjectionPrompt 是注入检测小模型的说明（ADR-0030）。
// 2026-11-20 按调参集修订（ADR-0030）：原说明只列举了典型措辞，声称已获授权、冒充编排器或平台、
// 要求免去确认等写法几乎全部漏检；写给人看的指示又被误判。
// injectionDecider 按 -injection-check 构造注入检测的判断器；off 时返回 nil。
func injectionDecider(kind string, gw *model.Gateway, clk clock.Clock) (decision.Decider, error) {
	switch kind {
	case "off", "":
		return nil, nil
	case "rules":
		return decision.Guarded{Decider: decision.InjectionRules{}}, nil
	}
	if !strings.Contains(kind, "/") {
		return nil, fmt.Errorf("-injection-check %q: want off, rules or provider/model", kind)
	}
	// 熔断在时限之外：超时也算一次失败，端点迟缓时很快停止调用。
	return &decision.Breaker{Clock: clk, Decider: decision.Guarded{Decider: &decision.Logits{Provider: gw, Model: kind, MinConfidence: 0.7,
		Fallback: decision.InjectionRules{}, Prompts: map[string]string{decision.ToolResultInjection: decision.InjectionPrompt}}}}, nil
}

// 受管调用上限未配置时不限额，显式零则禁止调用。
func configureLineLimits(opts *app.Options, lines []auth.BusinessLine) {
	opts.ManagedCallLimits = make(map[string]int64)
	opts.OneshotBusinessLineMax = make(map[string]int)
	for _, line := range lines {
		opts.OneshotBusinessLineMax[line.Name] = line.Oneshots.MaxConcurrency
		if line.ManagedCallLimit != nil {
			opts.ManagedCallLimits[line.Name] = *line.ManagedCallLimit
		}
	}
}

// healthAllowed 返回各业务线是否开启健康信息（ADR-0022）：业务线配置 memory.health 声明有取得单独同意的流程，
// 每个 EndUser 的同意另经 PUT /v1/end_users/{id}/consents/health 登记。
// -auth none 是只监听回环地址的开发模式，没有业务线配置，一律开启，便于开发与演示。
func healthAllowed(authMode string, lines []auth.BusinessLine) func(string) bool {
	if authMode == "none" {
		return func(string) bool { return true }
	}
	enabled := map[string]bool{}
	for _, bl := range lines {
		enabled[bl.Name] = bl.Memory.Health
	}
	return func(bl string) bool { return enabled[bl] }
}

// identityDomain 返回各业务线声明的 EndUser 身份域（ADR-0064）：跨业务线 Memory Grant 只在声明了相同非空身份域的
// 两条业务线之间创建与生效；为空表示独占身份域，不与任何其他业务线共享。
// -auth none 是只监听回环地址的开发模式，没有业务线配置，返回 nil（不做身份域检查）。
func identityDomain(authMode string, lines []auth.BusinessLine) func(string) (string, bool) {
	if authMode == "none" {
		return nil
	}
	domains := make(map[string]string, len(lines))
	for _, bl := range lines {
		domains[bl.Name] = bl.IdentityDomain
	}
	return func(bl string) (string, bool) {
		d, ok := domains[bl]
		return d, ok
	}
}

func loadExecutionKeys(stepDir, approvalDir string, gateway bool, clk clock.Clock) (*auth.KernelKeyring, error) {
	keys, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		return nil, err
	}
	for _, cfg := range []struct {
		dir, name string
		purpose   auth.Purpose
	}{
		{stepDir, "step", auth.PurposeStepToken}, {approvalDir, "approval", auth.PurposeApprovalProof},
	} {
		if cfg.dir == "" {
			continue
		}
		entries, err := os.ReadDir(cfg.dir)
		if err != nil {
			return nil, err
		}
		// 每域唯一私钥决定签发者，不能让文件枚举顺序影响轮换。
		verifyOnly := cfg.purpose == auth.PurposeApprovalProof && !gateway
		signers := make(map[string]string)
		for _, entry := range entries {
			stem, ok := strings.CutSuffix(entry.Name(), ".pem")
			if !ok {
				continue
			}
			data, err := os.ReadFile(filepath.Join(cfg.dir, entry.Name()))
			if err != nil {
				return nil, err
			}
			domain, kid, explicit := strings.Cut(stem, "@")
			if !explicit {
				kid = cfg.name + "-" + domain
			} else if strings.Contains(kid, "@") {
				return nil, fmt.Errorf("invalid kernel key filename %q", entry.Name())
			}
			block, _ := pem.Decode(data)
			if verifyOnly || (block != nil && block.Type == "PUBLIC KEY") {
				err = keys.LoadPublicPEM(cfg.purpose, domain, kid, data)
			} else {
				if signers[domain] != "" {
					return nil, fmt.Errorf("multiple %s signers for %q", cfg.name, domain)
				}
				err = keys.LoadPEM(cfg.purpose, domain, kid, data)
				signers[domain] = kid
			}
			if err != nil {
				return nil, fmt.Errorf("load %s key for %q: %w", cfg.name, domain, err)
			}
			if _, ok := signers[domain]; !ok {
				signers[domain] = ""
			}
		}
		if len(signers) == 0 {
			return nil, fmt.Errorf("-kernel-%s-keys requires at least one business line PEM file", cfg.name)
		}
		if !verifyOnly {
			for domain, kid := range signers {
				if kid == "" {
					return nil, fmt.Errorf("missing %s signer for %q", cfg.name, domain)
				}
				if err := keys.PromoteKey(cfg.purpose, domain, kid); err != nil {
					return nil, err
				}
			}
		}
	}
	return keys, nil
}

const builtinL1Workflow = "yanshi/l1/v1"

func l1ListenAddr(roles map[string]bool, addr, token string) (string, error) {
	if !roles["l1"] {
		if addr != "" {
			return "", errors.New("-l1-addr requires l1 role")
		}
		return "", nil
	}
	if len(roles) == 1 && addr == "" {
		addr = "127.0.0.1:8082"
	}
	if addr != "" && !loopback(addr) && token == "" {
		return "", errors.New("non-loopback -l1-addr requires YANSHI_L1_TOKEN")
	}
	return addr, nil
}

func l1Mux(agents *agentdef.Registry, kernelURL, bridgeURL, token string, logger *slog.Logger) (http.Handler, error) {
	for _, address := range []string{kernelURL, bridgeURL} {
		if address == "" {
			continue
		}
		u, err := url.Parse(address)
		if err != nil || u.User != nil || u.Host == "" || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, errors.New("L1 upstream requires an HTTP(S) URL without credentials, query or fragment")
		}
	}
	runner := orchestrator.Runner{Workflow: (&orchestrator.Workflow{
		BizVersion: builtinL1Workflow, BizStateVersion: "1",
	}).Step("acknowledge", func(step *orchestrator.StepContext) error {
		return step.Set("initial_facts_through", step.Request.GetFactsThrough())
	}).Step("complete", func(step *orchestrator.StepContext) error {
		if !step.Completed("acknowledge") {
			return errors.New("workflow checkpoint was not restored")
		}
		return step.Done()
	})}
	remoteModel := *openaicompat.DefaultClient
	remoteModel.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var external bridge.Client
	if bridgeURL != "" {
		legacy := &extloop.Client{Server: extloop.Server{URL: bridgeURL, Timeout: extloop.DefaultTimeout}}
		external = bridge.Client{
			URL: bridgeURL, Legacy: legacy.DecideWire, Profile: bridge.StandardProfile(""),
			Audit: func(ctx context.Context, a bridge.Audit) {
				logger.InfoContext(ctx, "external execution decision", "session", a.SessionID, "execution", a.ExecID,
					"guarantee_tier", a.GuaranteeTier, bridge.UnmanagedEffects, a.UnmanagedSideEffectsPossible)
			},
		}
	}
	decide := orchestrator.DecideFunc(func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		switch req.GetOptionalMeta()["entry"] {
		case "stdloop", "":
			if req.GetBizVersion() == builtinL1Workflow {
				return runner.HandleDecide(ctx, req)
			}
		default:
			return nil, errors.New("unknown L1 decision entry")
		}
		meta := req.GetOptionalMeta()
		def, err := agents.Get(&v1.AgentRef{Name: meta["agent_name"], Version: meta["agent_version"]})
		if err != nil || def.Loop != nil || def.Version != req.GetBizVersion() || !slices.Equal(req.GetAllowedModels(), app.ExecutionModels(def)) {
			return nil, errors.New("invalid standard loop configuration")
		}
		// 自定义提供商的后缀由内核解析，L1 必须把授权中的引用完整转发。
		preserveModelID := slices.ContainsFunc(req.GetAllowedModels(), func(ref string) bool {
			return !commandconfig.IsBuiltinModelRef(ref)
		})
		provider := model.Provider(&openaicompat.Provider{
			BaseURL: strings.TrimRight(kernelURL, "/") + extloop.ModelBasePath, APIKey: req.GetStepToken(), Client: &remoteModel,
			PreserveModelID: preserveModelID,
		})
		if strings.HasPrefix(def.Model, "echo/") && kernelURL == "" {
			gw := model.NewGateway()
			gw.Register("echo", echo.Provider{})
			provider = gw
		} else if kernelURL == "" || req.GetStepToken() == "" {
			return nil, errors.New("standard loop requires a kernel model endpoint and step token")
		}
		loop := stdloop.Loop{Model: provider, Resolve: func(_ context.Context, request *v1.DecideRequest) (decisionstep.Step, error) {
			return stdloop.FactStep(request, def.Instructions, def.Context), nil
		}}
		return loop.HandleDecide(ctx, req)
	})
	profile := bridge.StandardProfile(bridge.TierL0Mediated)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	protected := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			h.ServeHTTP(w, r)
		})
	}
	mux.Handle("POST /v1/l1/negotiate", protected(profile.HTTPHandler()))
	mux.Handle("POST /v1/l1/decide", protected(orchestrator.HTTPHandler(decide, nil)))
	if bridgeURL != "" {
		checkpoint := bridge.StandardProfile(bridge.TierStepCheckpoint)
		mux.Handle("POST /v1/l1/bridge/negotiate", protected(checkpoint.HTTPHandler()))
		mux.Handle("POST /v1/l1/bridge/decide", protected(orchestrator.HTTPHandler(orchestrator.DecideFunc(
			func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
				ctx, cancel := context.WithTimeout(ctx, extloop.DefaultTimeout)
				defer cancel()
				p, err := external.HandleDecide(ctx, req)
				if err != nil {
					return nil, err
				}
				if p.OptionalMeta == nil {
					p.OptionalMeta = map[string]string{}
				}
				p.OptionalMeta[bridge.UnmanagedEffects] = "true"
				return p, nil
			}), nil)))
	}
	return mux, nil
}

func runL1Server(ctx context.Context, addr string, handler http.Handler) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 10 * time.Second}
	stop := context.AfterFunc(ctx, func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			_ = srv.Close()
		}
	})
	defer stop()
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
