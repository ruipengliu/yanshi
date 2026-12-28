package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	adaptera2a "github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/faults"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const devSessionKeySecret = "yanshi-dev-session-key-secret-v1" //nolint:gosec // G101: dev-only placeholder secret, rejected outside -auth none

// runtimeSetup 只包含由配置构造的纯 L0 依赖。存储、端口与后台任务由 serve 在预检通过后管理。
type runtimeSetup struct {
	a2aRegs       []wiring.AdapterRegistration
	extRegs       []wiring.AdapterRegistration
	extClients    map[string]*httpadapter.Client
	opts          wiring.Options
	targets       *target.MemRegistry
	lines         []auth.BusinessLine
	prices        *usage.PriceList
	limits        map[string]usage.Limits
	clientAccess  *auth.ClientAccess
	jwtVerifier   *auth.JWT
	outboxTokens  *outbox.TokenCodec
	traceExporter *tracing.Exporter
}

func parseAllowRelay(raw string) (policy.RelayPolicy, error) {
	allowed := make(map[string]map[string]bool)
	for i, entry := range splitTrimmed(raw) {
		bl, dest, ok := strings.Cut(entry, "=")
		bl, dest = strings.TrimSpace(bl), strings.TrimSpace(dest)
		if !ok || bl == "" || dest == "" {
			return nil, fmt.Errorf("invalid -allow-relay entry #%d (want business_line=destination or *)", i+1)
		}
		if allowed[bl] == nil {
			allowed[bl] = make(map[string]bool)
		}
		allowed[bl][dest] = true
	}
	return func(_ context.Context, businessLine, destination string) (bool, error) {
		m := allowed[businessLine]
		return m != nil && (m["*"] || m[destination]), nil
	}, nil
}

func prepareRuntime(cfg *serveConfig, mcpSource capability.MCPSource, logger *slog.Logger) (*runtimeSetup, error) {
	roles := cfg.roles
	providers, err := cli.LoadProviders(cfg.providersPath)
	if err != nil {
		return nil, errors.New("cannot load -providers, check provider definitions and credentials")
	}
	modelLimits, err := cli.ConfigureModelLimits(cfg.modelLimits, cfg.minBackgroundSet)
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
	targets, err := loadServeTargets(cfg.targetsDirs, cfg.targetsExplicit)
	if err != nil {
		return nil, err
	}
	clk := clock.Real{}
	verifier, nodeAuth, lines, err := authenticator(cfg.authMode, cfg.addr, cfg.blDir, cfg.audience, cfg.insecureRemote, clk)
	if err != nil {
		return nil, err
	}
	var jwtVerifier *auth.JWT
	if jv, ok := verifier.(*auth.JWT); ok {
		jwtVerifier = jv
		if jv.HasJWKS() {
			rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			rerr := jv.RefreshJWKS(rctx)
			cancel()
			if rerr != nil {
				return nil, errors.New("initial JWKS refresh failed for -businesslines")
			}
		}
	}
	var kernelKeys *auth.KernelKeyring
	if (roles["gateway"] || roles["worker"]) && (cfg.kernelStepKeys != "" || cfg.kernelApprovalKeys != "" || cfg.kernelExecutionKeys != "") {
		kernelKeys, err = loadRoleKeys(cfg.kernelStepKeys, cfg.kernelApprovalKeys, cfg.kernelExecutionKeys, roles["gateway"], roles["worker"], clk)
		if err != nil {
			return nil, err
		}
		if cfg.production {
			approvals := approvalSignerDomains(kernelKeys)
			for _, target := range targets.ListAll("") {
				if roles["gateway"] && !approvals[target.BusinessLine] {
					return nil, fmt.Errorf("-production requires a signing key in -kernel-approval-keys for business line %q", target.BusinessLine)
				}
				if cfg.workerHandles(target.BusinessLine) && !kernelKeys.CanSignExecutionProof(target.BusinessLine) {
					return nil, fmt.Errorf("-production requires a signing key in -kernel-execution-keys for business line %q", target.BusinessLine)
				}
			}
		}
	} else if roles["sandbox"] && cfg.kernelExecutionKeys != "" {
		// 独立沙箱控制器只挂载公钥，不读取步令牌目录。
		kernelKeys, err = loadRoleKeys("", cfg.kernelApprovalKeys, cfg.kernelExecutionKeys, false, false, clk)
		if err != nil {
			return nil, err
		}
	}
	var clientAccess *auth.ClientAccess
	if cfg.authMode == "jwt" {
		clientAccess, err = auth.NewClientAccess(lines)
		if err != nil {
			return nil, err
		}
		if err := checkTargetStepKeys(targets, kernelKeys, roles, cfg.production, logger); err != nil {
			return nil, err
		}
	}
	if cfg.authMode == "none" && !loopback(cfg.addr) {
		logger.Warn("-auth none on a non-loopback address (-insecure-remote): anyone on this network can act as any user; debugging only", "addr", cfg.addr)
	}
	if cfg.loopModelMax <= 0 {
		return nil, errors.New("-loop-model-concurrency must be positive")
	}
	if kernelKeys != nil && kernelKeys.HasStepKeys() && modelLimits.MaxConcurrency > 0 && cfg.loopModelMax >= modelLimits.MaxConcurrency {
		return nil, errors.New("-loop-model-concurrency must be positive and below -model-concurrency")
	}
	prices, limits, err := loadPricing(cfg.pricing, lines, targets, logger, providers)
	if err != nil {
		return nil, err
	}
	moderator, err := moderatorFor(cfg.moderationKind, cfg.moderationURL, cfg.moderationTerms, cfg.moderationTimeout, logger)
	if err != nil {
		return nil, err
	}
	var disclosureHooks []policy.RiskHook
	for _, hookURL := range splitTrimmed(cfg.disclosureHookURL) {
		h, err := httpadapter.NewDisclosureHookClient(hookURL, os.Getenv("YANSHI_DISCLOSURE_HOOK_TOKEN"), 3*time.Second, nil)
		if err != nil {
			return nil, fmt.Errorf("-disclosure-hook-url: %w", err)
		}
		disclosureHooks = append(disclosureHooks, h)
	}
	var acceptRelay policy.RelayPolicy
	if cfg.relayPolicyURL != "" {
		rc, err := httpadapter.NewRelayPolicyClient(cfg.relayPolicyURL, os.Getenv("YANSHI_RELAY_POLICY_TOKEN"), 2*time.Second, nil)
		if err != nil {
			return nil, fmt.Errorf("-relay-policy-url: %w", err)
		}
		acceptRelay = rc.AcceptRelay
	} else if cfg.allowRelay != "" {
		acceptRelay, err = parseAllowRelay(cfg.allowRelay)
		if err != nil {
			return nil, err
		}
	}
	var injector *faults.Injector
	if cfg.faultsOn {
		injector = &faults.Injector{}
		logger.Warn("fault injection enabled (-faults): debug deployments only")
	}
	gw := providers.Gateway(logger, modelLimits, providerLimits, injector)
	speechProvider, err := providers.Speech(cfg.asrModel, cfg.ttsModel, cfg.ttsVoice)
	if err != nil {
		return nil, fmt.Errorf("speech provider: %w", err)
	}
	var pusher notify.Pusher = notify.LogPusher{Logger: logger}
	if cfg.pushWebhookURL != "" {
		pusher = &notify.WebhookPusher{
			URL:    cfg.pushWebhookURL,
			Secret: os.Getenv("YANSHI_PUSH_WEBHOOK_SECRET"),
			Clock:  clk,
		}
	}
	var waker node.Waker
	if cfg.wakeWebhookURL != "" {
		waker = &node.WebhookWaker{
			URL:    cfg.wakeWebhookURL,
			Secret: os.Getenv("YANSHI_WAKE_WEBHOOK_SECRET"),
			Clock:  clk,
			Logger: logger,
		}
	}

	loopMax := cfg.loopModelMax
	if loopMax <= 0 {
		loopMax = modelapi.DefaultEndpointMax
	}
	opts := wiring.Options{
		Clock:          clk,
		Targets:        targets,
		MCP:            mcpSource,
		ApprovalFields: map[string]func(*v2.EffectIntent) ([]string, error){adaptera2a.AdapterID: adaptera2a.ApprovalParams},
		Security: wiring.SecurityOptions{
			RequireControlledDispatch: cfg.production,
			Auth:                      verifier,
			ClientAccess:              clientAccess,
			SessionKeySecret:          sessionKeySecret,
			KernelKeys:                kernelKeys,
			OutboxTokens:              outboxTokens,
			NodeAuth:                  nodeAuth,
			AcceptRelay:               acceptRelay,
			DisclosureHooks:           disclosureHooks,
			ConsentEnabled:            consentEnabled(cfg.authMode, lines),
			IdentityDomain:            identityDomain(cfg.authMode, lines),
			Moderator:                 moderator,
		},
		Models: wiring.ModelOptions{
			Model:        gw,
			Speech:       speechProvider,
			ASRModel:     cfg.asrModel,
			TTSModel:     cfg.ttsModel,
			LoopModelMax: loopMax,
		},
		Limits: wiring.LimitOptions{
			DefaultTimeout: 30 * time.Minute,
			NodeCacheTTL:   10 * time.Second,
			LeaseTTL:       cfg.leaseTTL,
			DrainTimeout:   cfg.drainTimeout,
			SandboxTools:   cfg.sbx.Enabled(),
		},
		Observability: wiring.ObservabilityOptions{
			Logger:   logger,
			Pusher:   pusher,
			Waker:    waker,
			Injector: injector,
		},
	}
	if roles["gateway"] {
		opts.Models.Realtime = cli.RealtimeGateway(logger)
	}
	a2aRegs, extRegs, extClients, err := cfg.configureAdapterCatalog(&opts)
	if err != nil {
		return nil, err
	}
	configureLineLimits(&opts, lines)
	// 配置全部通过后才启动导出协程，随返回的运行时释放。
	var traceExp *tracing.Exporter
	ep := cli.EnvOr("YANSHI_OTEL_EXPORTER_OTLP_ENDPOINT",
		cli.EnvOr("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")))
	if ep != "" {
		var err error
		instanceID, _ := os.Hostname()
		if instanceID == "" {
			instanceID = fmt.Sprintf("pid-%d", os.Getpid())
		}
		roleNames := strings.Join(slices.Sorted(maps.Keys(roles)), ",")
		traceExp, err = tracing.NewExporter(tracing.ExporterConfig{
			Endpoint:    ep,
			ServiceName: cli.EnvOr("OTEL_SERVICE_NAME", "yanshi"),
			InstanceID:  cli.EnvOr("OTEL_SERVICE_INSTANCE_ID", instanceID),
			Roles:       roleNames,
			Headers:     parseOTLPHeaders(cli.EnvOr("OTEL_EXPORTER_OTLP_TRACES_HEADERS", os.Getenv("OTEL_EXPORTER_OTLP_HEADERS"))),
		})
		if err != nil {
			return nil, fmt.Errorf("otlp trace exporter: %w", err)
		}
		logger.Info("otlp trace exporter configured", "service", cli.EnvOr("OTEL_SERVICE_NAME", "yanshi"))
	}
	switch {
	case cfg.trace && traceExp != nil:
		opts.Observability.Tracer = tracing.NewWithExporter(logger, traceExp)
	case traceExp != nil:
		opts.Observability.Tracer = tracing.NewWithExporter(nil, traceExp)
	case cfg.trace:
		opts.Observability.Tracer = tracing.New(logger)
	}
	return &runtimeSetup{
		a2aRegs: a2aRegs, extRegs: extRegs, extClients: extClients,
		opts: opts, targets: targets, lines: lines, prices: prices, limits: limits,
		clientAccess: clientAccess, jwtVerifier: jwtVerifier, outboxTokens: outboxTokens, traceExporter: traceExp,
	}, nil
}

func (cfg *serveConfig) workerHandles(line string) bool {
	return cfg.roles["worker"] && (len(cfg.workerLines) == 0 || slices.Contains(cfg.workerLines, line))
}

// loadRoleKeys 已保证 Gateway 加载的每个审批域均有可用私钥。
func approvalSignerDomains(keys *auth.KernelKeyring) map[string]bool {
	domains := make(map[string]bool)
	if keys != nil {
		for _, key := range keys.JWKS().Keys {
			if key.Purpose == auth.PurposeApprovalProof {
				domains[key.Domain] = true
			}
		}
	}
	return domains
}

func checkTargetStepKeys(targets *target.MemRegistry, keys *auth.KernelKeyring, roles map[string]bool, production bool, logger *slog.Logger) error {
	if !roles["gateway"] && !roles["worker"] {
		return nil
	}
	for _, t := range targets.ListAll("") {
		if len(t.AllowedModels) == 0 {
			continue
		}
		if keys == nil || !keys.CanSignStepToken(t.BusinessLine) {
			if production {
				return fmt.Errorf("-production requires a step-token signing key in -kernel-step-keys for business line %q (target %q version %q)", t.BusinessLine, t.ID, t.Version)
			}
			logger.Warn("target allows kernel model calls but no step-token signing key is loaded for its business line",
				"business_line", t.BusinessLine, "target", t.ID, "version", t.Version)
		}
	}
	return nil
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
		sessionKeySecret, err = os.ReadFile(filepath.Clean(cfg.sessionKeySecretFile)) //nolint:gosec // G703: operator-supplied CLI config path
		if err != nil {
			return nil, nil, errors.New("cannot read -session-key-secret-file")
		}
	}
	if (len(sessionKeySecret) != 0 || cfg.sessionKeySecretFile != "") && len(sessionKeySecret) < 32 {
		return nil, nil, fmt.Errorf("session key secret must contain at least 32 bytes")
	}
	if len(sessionKeySecret) == 0 {
		if cfg.authMode != "none" {
			return nil, nil, fmt.Errorf("gateway requires YANSHI_SESSION_KEY_SECRET or -session-key-secret-file")
		}
		sessionKeySecret = []byte(devSessionKeySecret)
		logger.Warn("using a development session key secret; set YANSHI_SESSION_KEY_SECRET for production")
	}
	return sessionKeySecret, outboxTokens, nil
}

// parseOTLPHeaders 按 OpenTelemetry 规范解析逗号分隔的 k=v 请求头（支持 URL 百分号编码）。
func parseOTLPHeaders(raw string) map[string]string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	out := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k == "" {
			continue
		}
		if dec, err := url.PathUnescape(v); err == nil {
			v = dec
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
