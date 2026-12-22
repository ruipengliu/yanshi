package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	adaptera2a "yanshi/internal/adapter/a2a"
	"yanshi/internal/app"
	"yanshi/internal/auth"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/commandconfig"
	"yanshi/internal/extloop"
	"yanshi/internal/faults"
	"yanshi/internal/notify"
	"yanshi/internal/outbox"
	"yanshi/internal/tracing"
	"yanshi/internal/usage"
)

const devSessionKeySecret = "yanshi-dev-session-key-secret-v1"

// runtimeSetup 只包含由配置构造的依赖。存储、端口和后台任务由 serve 在预检通过后管理。
type runtimeSetup struct {
	opts         app.Options
	defs         *serveDefinitions
	lines        []auth.BusinessLine
	prices       *usage.PriceList
	limits       map[string]usage.Limits
	clientAccess *auth.ClientAccess
	outboxTokens *outbox.TokenCodec
}

func prepareRuntime(cfg *serveConfig, mcpSource capability.MCPSource, logger *slog.Logger) (*runtimeSetup, error) {
	roles := cfg.roles
	var tracer *tracing.Tracer
	if cfg.trace {
		tracer = tracing.New(logger)
	}
	providers, err := commandconfig.LoadProviders(cfg.providersPath)
	if err != nil {
		return nil, err
	}
	modelLimits, err := commandconfig.ConfigureModelLimits(cfg.modelLimits, cfg.minBackgroundSet)
	if err != nil {
		return nil, err
	}
	providerLimits, err := providers.ModelLimits(modelLimits, cfg.minBackgroundSet, cfg.modelLimitSpecs)
	if err != nil {
		return nil, err
	}

	sessionKeySecret, outboxTokens, err := cfg.gatewaySecrets(logger)
	if err != nil {
		return nil, err
	}
	defs, err := loadServeDefinitions(cfg, modelLimits.MaxConcurrency)
	if err != nil {
		return nil, err
	}
	agents, shots := defs.agents, defs.shots
	clk := clock.Real{}
	verifier, nodeAuth, lines, err := authenticator(cfg.authMode, cfg.addr, cfg.blDir, cfg.audience, cfg.insecureRemote, clk)
	if err != nil {
		return nil, err
	}
	var kernelKeys *auth.KernelKeyring
	if (roles["gateway"] || roles["worker"]) && (cfg.kernelStepKeys != "" || cfg.kernelApprovalKeys != "") {
		kernelKeys, err = loadExecutionKeys(cfg.kernelStepKeys, cfg.kernelApprovalKeys, roles["gateway"], clk)
		if err != nil {
			return nil, err
		}
	}
	var definitionAccess app.DefinitionAccess
	var clientAccess *auth.ClientAccess
	if cfg.authMode == "jwt" {
		access, err := auth.NewDefinitionAccess(lines)
		if err != nil {
			return nil, err
		}
		definitionAccess = access
		clientAccess, err = auth.NewClientAccess(lines)
		if err != nil {
			return nil, err
		}
	}
	if cfg.authMode == "none" && !loopback(cfg.addr) {
		logger.Warn("-auth none on a non-loopback address (-insecure-remote): anyone on this network can act as any user; debugging only", "addr", cfg.addr)
	}
	loopServers, err := extloop.LoadDir(cfg.loopsDir)
	if err != nil {
		return nil, fmt.Errorf("load loops: %w", err)
	}
	if err := checkLoopAgents(lines, agents, loopServers, logger); err != nil {
		return nil, fmt.Errorf("loops: %w", err)
	}
	if roles["gateway"] || roles["worker"] {
		if err := checkV2LoopStepKeys(agents, loopServers, kernelKeys, cfg.authMode, logger); err != nil {
			return nil, fmt.Errorf("loops: %w", err)
		}
	}
	// 端点的调用与 Run 的交互调用同类准入，合计上限须给内置循环留出名额。
	if len(loopServers) > 0 && (cfg.loopModelMax <= 0 || (modelLimits.MaxConcurrency > 0 && cfg.loopModelMax >= modelLimits.MaxConcurrency)) {
		return nil, errors.New("-loop-model-concurrency must be positive and below -model-concurrency")
	}
	prices, limits, err := loadPricing(cfg.pricing, lines, agents, loopServers, logger, providers, cfg.injectionCheck, shots)
	if err != nil {
		return nil, err
	}
	moderator, err := moderatorFor(cfg.moderationKind, cfg.moderationURL, cfg.moderationTerms, cfg.moderationTimeout, logger)
	if err != nil {
		return nil, err
	}
	var injector *faults.Injector
	if cfg.faultsOn {
		injector = &faults.Injector{}
		logger.Warn("fault injection enabled (-faults): debug deployments only")
	}
	gw := providers.Gateway(logger, modelLimits, providerLimits, injector)
	injection, err := injectionDecider(cfg.injectionCheck, gw, clk)
	if err != nil {
		return nil, err
	}
	opts := app.Options{
		ApprovalFields: map[string]func(*v1.EffectIntent) ([]string, error){adaptera2a.AdapterID: adaptera2a.ApprovalParams},
		EntryARollout:  cfg.entryARollout, UnifiedText: cfg.textRollout, UnifiedRead: cfg.readRollout,
		Clock: clk, Agents: agents, Model: gw, NodeAuth: nodeAuth,
		MCP:              mcpSource,
		DefinitionAccess: definitionAccess,
		SessionKeySecret: sessionKeySecret,
		KernelKeys:       kernelKeys,
		Oneshots:         shots, OneshotMax: cfg.oneshotMax, OneshotWait: cfg.oneshotWait, OneshotDeadline: cfg.oneshotDeadline,
		OperationAuth: verifier,
		SandboxTools:  cfg.sbx.Enabled(), DefaultTimeout: 30 * time.Minute, NodeCacheTTL: 10 * time.Second,
		BackgroundGrace: cfg.backgroundGrace, BackgroundTimeout: cfg.backgroundTimeout,
		Moderator: moderator, Injector: injector, InjectionCheck: injection,
		// 提醒（ADR-0024）：推送通道目前是日志桩。
		Pusher:        notify.LogPusher{Logger: logger},
		HealthAllowed: healthAllowed(cfg.authMode, lines),
		// -auth none 没有业务线服务端来登记同意，视为所有 EndUser 都已同意（ADR-0022第 4 条）。
		HealthEveryone: cfg.authMode == "none",
		IdentityDomain: identityDomain(cfg.authMode, lines),
		LeaseTTL:       cfg.leaseTTL, DrainTimeout: cfg.drainTimeout, Logger: logger,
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
	return &runtimeSetup{
		opts: opts, defs: defs, lines: lines, prices: prices, limits: limits,
		clientAccess: clientAccess, outboxTokens: outboxTokens,
	}, nil
}

func (cfg *serveConfig) gatewaySecrets(logger *slog.Logger) ([]byte, *outbox.TokenCodec, error) {
	if !cfg.roles["gateway"] {
		return nil, nil, nil
	}
	outboxTokens, err := loadOutboxTokens(cfg.outboxTokenFile)
	if err != nil {
		return nil, nil, err
	}
	sessionKeySecret := []byte(os.Getenv("YANSHI_SESSION_KEY_SECRET"))
	if cfg.sessionKeySecretFile != "" {
		sessionKeySecret, err = os.ReadFile(cfg.sessionKeySecretFile)
		if err != nil {
			return nil, nil, fmt.Errorf("read session key secret file: %w", err)
		}
	}
	if (len(sessionKeySecret) != 0 || cfg.sessionKeySecretFile != "") && len(sessionKeySecret) < 32 {
		return nil, nil, fmt.Errorf("session key secret must contain at least 32 bytes")
	}
	// SDK 每次创建都带幂等键：网关缺少密钥时创建会全部失败，所以启动时就拒绝，而不是运行时才暴露。
	// -auth none 只用于开发且信任自报身份，各进程取同一个固定值，拆分角色的本地部署也一致。
	if len(sessionKeySecret) == 0 {
		if cfg.authMode != "none" {
			return nil, nil, fmt.Errorf("gateway requires YANSHI_SESSION_KEY_SECRET or -session-key-secret-file (ADR-0059)")
		}
		sessionKeySecret = []byte(devSessionKeySecret)
		logger.Warn("using a development session key secret; set YANSHI_SESSION_KEY_SECRET for production")
	}
	return sessionKeySecret, outboxTokens, nil
}
