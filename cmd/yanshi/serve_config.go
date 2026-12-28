package main

import (
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

// allRoles 是纯 L0 serve 的全部角色；单进程部署承担全部角色。
var allRoles = []string{"gateway", "worker", "sandbox", "janitor", "adapter"}

// -production 网关未显式配置准入保护时的默认过载上限；显式传 0 可关闭单项保护。
const (
	defaultProdAdmissionClusterMaxReady         = 2000
	defaultProdAdmissionClusterMaxActivePerUser = 32
	defaultProdAdmissionMaxWait                 = 30 * time.Second
	defaultProdGatewayMaxUserStreams            = 32
)

// parseRoles 解析 -roles；all 展开为同一进程上的全部角色。
func parseRoles(list string) (map[string]bool, error) {
	roles := map[string]bool{}
	for _, r := range strings.Split(list, ",") {
		r = strings.TrimSpace(r)
		if r == "all" {
			for _, a := range allRoles {
				roles[a] = true
			}
			continue
		}
		if !slices.Contains(allRoles, r) {
			return nil, fmt.Errorf("unknown role in -roles (%s | all)", strings.Join(allRoles, " | "))
		}
		roles[r] = true
	}
	return roles, nil
}

// serveConfig 保存进程参数，按职责拆分为存储、运行时、鉴权安全与模型配置。
type serveConfig struct {
	configPath          string
	production          bool
	shards, addr        string
	rolesFlag           string
	targetsDirs         string
	targetsExplicit     bool
	consoleOn           bool
	faultsOn            bool
	loopModelMax        int
	workers             int
	interactiveWorkers  int
	workerPool          string
	workerBusinessLines string
	drainTimeout        time.Duration
	logFormat           string
	trace               bool

	storageKind, dsn, listenDSN string
	notifyShards                int
	migrate                     bool

	mcpDir, kernelApprovalKeys, kernelStepKeys, kernelExecutionKeys string
	adapterJWKSFile, adapterJWKSURL, executionCheckURL              string
	adapterCatalog, a2aAdapterURL                                   string
	adapterEndpoints                                                string
	adapterAddr, a2aConfig, adapterURL                              string
	pushWebhookURL, wakeWebhookURL                                  string
	disclosureHookURL, relayPolicyURL, allowRelay                   string
	asrModel, ttsModel, ttsVoice                                    string

	controllers                             int
	blobKind, blobDir, s3Endpoint, s3Bucket string
	s3SSL, s3IAMAuth                        bool
	peerAddr, peerAdvertise                 string
	leaseTTL                                time.Duration

	authMode, outboxTokenFile, sessionKeySecretFile string
	insecureRemote                                  bool
	blDir, audience, pricing                        string
	moderationKind, moderationURL, moderationTerms  string
	moderationTimeout                               time.Duration
	allowUnmoderatedProd                            bool
	admissionMaxReady, admissionMaxActivePerUser    int
	admissionClusterMaxReady                        int
	admissionClusterMaxActivePerUser                int
	admissionMaxWait, admissionResumeWait           time.Duration
	usageRetention, callPlaybackGrace               time.Duration
	gatewayUserRPS, gatewayLineRPS                  float64
	gatewayUserBurst, gatewayLineBurst              int
	gatewayMaxUserStreams                           int

	providersPath    string
	sbx              *cli.SandboxFlags
	roles            map[string]bool
	workerLines      []string
	modelLimits      model.Limits
	modelLimitSpecs  multiFlag
	minBackgroundSet bool
}

func parseServeConfig(args []string) (*serveConfig, error) {
	var cfg serveConfig
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	cli.PrivateStringVar(fs, &cfg.configPath, "config", os.Getenv("YANSHI_CONFIG"), "声明式 YAML 配置文件路径（命令行显式参数优先）")
	fs.BoolVar(&cfg.production, "production", false, "启用生产部署配置检查，在连接存储和启动工作进程前拒绝开发配置")
	cli.PrivateStringVar(fs, &cfg.shards, "shards", os.Getenv("YANSHI_SHARDS"), "所有角色共用的分片部署配置 JSON（要求 storage=postgres）")
	fs.StringVar(&cfg.addr, "addr", "127.0.0.1:8080", "HTTP 监听地址")
	fs.StringVar(&cfg.rolesFlag, "roles", strings.Join(allRoles, ","), "本进程承担的角色：gateway、worker、sandbox、janitor、adapter；全部角色等价于单进程部署")
	fs.StringVar(&cfg.targetsDirs, "targets", "targets", "Execution Target YAML 目录，多个目录以逗号分隔")
	fs.BoolVar(&cfg.consoleOn, "console", false, "挂载 L0 检查与混沌控制台（/console、/call）；禁止在 -production 下启用")
	fs.IntVar(&cfg.loopModelMax, "loop-model-concurrency", modelapi.DefaultEndpointMax,
		"经内核 v2 模型端点调用的合计并发上限，须小于受限的模型并发上限")
	fs.IntVar(&cfg.workers, "workers", 4, "Worker 数量")
	fs.IntVar(&cfg.interactiveWorkers, "interactive-workers", -1, "其中只认领交互工作的 Worker 数：默认为 Worker 数的四分之一")
	fs.StringVar(&cfg.workerPool, "worker-pool", "mixed", "本进程 Worker 的池：mixed | interactive | any")
	fs.StringVar(&cfg.workerBusinessLines, "worker-business-lines", "", "本进程全部 Worker 认领的业务线，逗号分隔；为空时不限")
	fs.DurationVar(&cfg.drainTimeout, "drain-timeout", 20*time.Second, "优雅停机时等待进行中单步完成的上限，之后移交执行")
	fs.StringVar(&cfg.logFormat, "log-format", "text", "stderr 日志格式：text | json")
	fs.BoolVar(&cfg.trace, "trace", false, "记录执行主链的零 PII 追踪记录")
	fs.StringVar(&cfg.storageKind, "storage", "memory", "存储：memory | postgres")
	cli.PrivateStringVar(fs, &cfg.dsn, "pg-dsn", cli.EnvOr("YANSHI_PG_DSN", devPGDSN), "PostgreSQL 地址（storage=postgres）；可以是 PgBouncer 的事务池")
	cli.PrivateStringVar(fs, &cfg.listenDSN, "pg-listen-dsn", os.Getenv("YANSHI_PG_LISTEN_DSN"), "直连 PostgreSQL 的地址，用于 LISTEN 与迁移锁")
	fs.IntVar(&cfg.notifyShards, "notify-shards", 1, "PostgreSQL 通知的分片数；所有进程须一致")
	fs.BoolVar(&cfg.migrate, "migrate", true, "启动时应用 PostgreSQL 迁移；生产中由 yanshi migrate 执行")
	cfg.sbx = cli.AddSandboxFlags(fs)

	fs.StringVar(&cfg.mcpDir, "mcp", "mcp", "远程 MCP Server 登记目录；不存在时不启用")
	fs.StringVar(&cfg.kernelApprovalKeys, "kernel-approval-keys", "", "审批密钥目录 <business_line>[@<kid>].pem")
	fs.StringVar(&cfg.kernelExecutionKeys, "kernel-execution-keys", "", "执行许可密钥目录 <business_line>[@<kid>].pem，仅 Worker 可加载私钥")
	fs.StringVar(&cfg.kernelStepKeys, "kernel-step-keys", "", "步令牌密钥目录 <business_line>[@<kid>].pem")
	cli.PrivateStringVar(fs, &cfg.adapterJWKSFile, "adapter-jwks-file", os.Getenv("YANSHI_ADAPTER_JWKS_FILE"), "独立 Adapter 的内核公钥 JWKS 文件")
	cli.PrivateStringVar(fs, &cfg.adapterJWKSURL, "adapter-jwks-url", os.Getenv("YANSHI_ADAPTER_JWKS_URL"), "独立 Adapter 的内核公钥 JWKS HTTPS 地址")
	cli.PrivateStringVar(fs, &cfg.executionCheckURL, "execution-check-url", os.Getenv("YANSHI_EXECUTION_CHECK_URL"), "独立 Adapter 在线复核的网关或端点 URL")
	fs.StringVar(&cfg.adapterAddr, "adapter-addr", "", "Adapter 的内部 HTTP 监听地址；没有 Worker 时默认 127.0.0.1:8081")
	cli.PrivateStringVar(fs, &cfg.adapterCatalog, "adapter-catalog", os.Getenv("YANSHI_ADAPTER_CATALOG"), "Gateway 和 Worker 使用的无凭据适配器目录 JSON 文件")
	cli.PrivateStringVar(fs, &cfg.a2aAdapterURL, "a2a-adapter-url", os.Getenv("YANSHI_A2A_ADAPTER_URL"), "Worker 访问的内部 A2A Adapter URL")
	cli.PrivateStringVar(fs, &cfg.adapterEndpoints, "adapter-endpoints", os.Getenv("YANSHI_ADAPTER_ENDPOINTS"), "外部通用 HTTP v2 效果适配器地址，逗号分隔 adapter_id=url")
	fs.StringVar(&cfg.a2aConfig, "a2a-config", "", "A2A 出站登记 JSON 文件，仅由 Adapter 角色读取")
	cli.PrivateStringVar(fs, &cfg.adapterURL, "adapter-url", os.Getenv("YANSHI_ADAPTER_URL"), "没有 Adapter 角色的 Worker 访问的内部 Adapter URL")
	cli.PrivateStringVar(fs, &cfg.pushWebhookURL, "push-webhook-url", os.Getenv("YANSHI_PUSH_WEBHOOK_URL"), "签名推送提醒 Webhook URL（密钥由 YANSHI_PUSH_WEBHOOK_SECRET 提供）")
	cli.PrivateStringVar(fs, &cfg.wakeWebhookURL, "wake-webhook-url", os.Getenv("YANSHI_WAKE_WEBHOOK_URL"), "签名离线设备唤醒 Webhook URL（密钥由 YANSHI_WAKE_WEBHOOK_SECRET 提供）")
	cli.PrivateStringVar(fs, &cfg.disclosureHookURL, "disclosure-hook-url", os.Getenv("YANSHI_DISCLOSURE_HOOK_URL"), "外部零 PII 披露风控钩子 HTTP(S) URL，逗号分隔（令牌由 YANSHI_DISCLOSURE_HOOK_TOKEN 提供）")
	cli.PrivateStringVar(fs, &cfg.relayPolicyURL, "relay-policy-url", os.Getenv("YANSHI_RELAY_POLICY_URL"), "外部跨业务线转发裁决 HTTP(S) URL（令牌由 YANSHI_RELAY_POLICY_TOKEN 提供）")
	cli.PrivateStringVar(fs, &cfg.allowRelay, "allow-relay", os.Getenv("YANSHI_ALLOW_RELAY"), "静态转发允许列表，逗号分隔 business_line=destination 或 business_line=*")
	cli.PrivateStringVar(fs, &cfg.asrModel, "asr-model", os.Getenv("YANSHI_ASR_MODEL"), "OpenAI 兼容语音识别模型引用（provider/model）")
	cli.PrivateStringVar(fs, &cfg.ttsModel, "tts-model", os.Getenv("YANSHI_TTS_MODEL"), "OpenAI 兼容语音合成模型引用（provider/model）")
	cli.PrivateStringVar(fs, &cfg.ttsVoice, "tts-voice", cli.EnvOr("YANSHI_TTS_VOICE", "alloy"), "OpenAI 兼容语音合成默认音色")
	fs.IntVar(&cfg.controllers, "sandbox-controllers", 2, "沙箱控制器数量")
	fs.StringVar(&cfg.blobKind, "blob", "fs", "工件内容存储：fs | s3")
	fs.StringVar(&cfg.blobDir, "blob-dir", "data/artifacts", "工件目录（blob=fs）")
	cli.PrivateStringVar(fs, &cfg.s3Endpoint, "s3-endpoint", cli.EnvOr("YANSHI_S3_ENDPOINT", "127.0.0.1:58333"), "S3 地址 host:port（blob=s3）")
	cli.PrivateStringVar(fs, &cfg.s3Bucket, "s3-bucket", cli.EnvOr("YANSHI_S3_BUCKET", "yanshi-artifacts"), "S3 桶")
	fs.BoolVar(&cfg.s3SSL, "s3-ssl", false, "S3 使用 HTTPS")
	fs.BoolVar(&cfg.s3IAMAuth, "s3-iam-auth", false, "S3 使用默认 IAM 凭据链（IRSA / Workload Identity / EnvAWS）")
	fs.StringVar(&cfg.peerAddr, "peer-addr", "", "内部监听地址：实时增量与 /metrics；storage=postgres 默认 127.0.0.1:0，off 表示关闭")
	fs.StringVar(&cfg.peerAdvertise, "peer-advertise", "", "其他进程访问本进程内部地址所用的 URL")
	fs.DurationVar(&cfg.leaseTTL, "lease-ttl", 10*time.Second, "工作队列租约时长（心跳为其 1/3）")
	fs.StringVar(&cfg.authMode, "auth", "none", "鉴权：none（仅回环）| jwt（业务线签发令牌）")
	cli.PrivateStringVar(fs, &cfg.outboxTokenFile, "outbox-v2-keys", os.Getenv("YANSHI_OUTBOX_V2_KEYS"), "出站流 v2 共享密钥环 JSON 文件")
	fs.StringVar(&cfg.sessionKeySecretFile, "session-key-secret-file", "", "建会话幂等密钥文件（至少 32 字节）；为空时读取 YANSHI_SESSION_KEY_SECRET")
	fs.BoolVar(&cfg.insecureRemote, "insecure-remote", false, "允许 -auth none 监听非回环地址（仅调试）")
	fs.StringVar(&cfg.blDir, "businesslines", "businesslines", "业务线公钥配置目录（auth=jwt）")
	fs.StringVar(&cfg.audience, "auth-audience", "yanshi", "本部署标识，令牌 aud 须包含它")
	fs.StringVar(&cfg.pricing, "pricing", "", "价格表；为空或不存在时用量只计 token")
	fs.StringVar(&cfg.moderationKind, "moderation", "none", "内容安全提供商：mock | http | none；逗号分隔为容灾链")
	cli.PrivateStringVar(fs, &cfg.moderationURL, "moderation-url", os.Getenv("YANSHI_MODERATION_URL"), "-moderation 包含 http 时的审核 Webhook 地址（多个以逗号分隔）")
	fs.StringVar(&cfg.moderationTerms, "moderation-terms", "", "mock 提供商关键词文件")
	fs.DurationVar(&cfg.moderationTimeout, "moderation-timeout", 3*time.Second, "容灾链每个提供商的时限")
	fs.BoolVar(&cfg.allowUnmoderatedProd, "allow-unmoderated-production", false, "显式允许在 -production 下使用 -moderation=none")
	fs.IntVar(&cfg.admissionMaxActivePerUser, "admission-max-active-per-user", 0, "每分片每业务线的单用户交互会话上限，含已领取的工作，0 表示关闭")
	fs.IntVar(&cfg.admissionMaxReady, "admission-max-ready", 0, "每分片每业务线交互队列可认领数达到此值时拒绝新执行，0 表示关闭")
	fs.IntVar(&cfg.admissionClusterMaxActivePerUser, "admission-cluster-max-active-per-user", 0, "集群级每业务线单用户交互会话上限（按 ceil(limit/N_shards) 缩放），0 表示关闭")
	fs.IntVar(&cfg.admissionClusterMaxReady, "admission-cluster-max-ready", 0, "集群级每业务线交互队列可认领上限（按 ceil(limit/N_shards) 缩放），0 表示关闭")
	fs.DurationVar(&cfg.admissionMaxWait, "admission-max-wait", 0, "Submit 准入等待上限，0 表示不启用")
	fs.DurationVar(&cfg.admissionResumeWait, "admission-resume-wait", 0, "Submit 准入恢复阈值，默认为上限一半")
	fs.BoolVar(&cfg.faultsOn, "faults", false, "调试部署：开启服务端故障注入与 /v2/debug/* 接口")
	fs.DurationVar(&cfg.usageRetention, "usage-retention", 400*24*time.Hour, "用量记录保留期")
	fs.DurationVar(&cfg.callPlaybackGrace, "call-playback-grace", 0, "通话预计播放结束宽限，0 使用默认 1 秒")
	fs.Float64Var(&cfg.gatewayUserRPS, "gateway-user-rps", 0, "网关单用户 RPS 令牌桶上限，0 不限")
	fs.IntVar(&cfg.gatewayUserBurst, "gateway-user-burst", 0, "网关单用户突发请求数上限，0 取 max(rps,1)")
	fs.Float64Var(&cfg.gatewayLineRPS, "gateway-line-rps", 0, "网关单业务线 RPS 令牌桶上限，0 不限")
	fs.IntVar(&cfg.gatewayLineBurst, "gateway-line-burst", 0, "网关单业务线突发请求数上限，0 取 max(rps,1)")
	fs.IntVar(&cfg.gatewayMaxUserStreams, "gateway-max-user-streams", 0, "网关单用户并发流式订阅上限，0 不限")
	fs.StringVar(&cfg.providersPath, "providers", "", "附加 OpenAI 兼容模型提供商 YAML 配置文件")
	cfg.modelLimits = cli.DefaultModelLimits
	fs.DurationVar(&cfg.modelLimits.Timeout, "model-timeout", cfg.modelLimits.Timeout, "一次模型调用时限")
	fs.DurationVar(&cfg.modelLimits.Deadline, "model-deadline", cfg.modelLimits.Deadline, "一次模型调用总时限；0 不限")
	fs.IntVar(&cfg.modelLimits.Retries, "model-retries", cfg.modelLimits.Retries, "模型调用暂时性失败重试次数")
	fs.IntVar(&cfg.modelLimits.MaxConcurrency, "model-concurrency", 0, "本进程对每个模型提供商并发调用上限，0 不限")
	fs.IntVar(&cfg.modelLimits.MinBackground, "model-min-background", 0, "后台最低在途份额")
	fs.Float64Var(&cfg.modelLimits.RPS, "model-rps", 0, "本进程对每个模型提供商 RPS 上限，0 不限")
	fs.IntVar(&cfg.modelLimits.BreakerThreshold, "model-breaker-threshold", 0, "连续上游失败触发模型熔断的阈值，0 禁用")
	fs.DurationVar(&cfg.modelLimits.BreakerCooldown, "model-breaker-cooldown", 0, "模型熔断冷却时长，0 使用默认 30 秒")
	fs.Var(&cfg.modelLimitSpecs, "model-limit", "覆盖指定提供商的准入参数，格式 provider:key=value[,key=value...]")
	if err := parseFlags(fs, args); err != nil {
		return nil, err
	}
	if fs.NArg() != 0 {
		return nil, errors.New("unexpected argument: serve accepts flags only")
	}
	explicit := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		explicit[f.Name] = true
	})
	if cfg.configPath != "" {
		if err := applyServeYAML(fs, explicit, cfg.configPath); err != nil {
			return nil, err
		}
	}
	configured := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		configured[f.Name] = true
		switch f.Name {
		case "model-min-background":
			cfg.minBackgroundSet = true
		case "targets":
			cfg.targetsExplicit = true
		}
	})
	var err error
	cfg.roles, err = parseRoles(cfg.rolesFlag)
	if err != nil {
		return nil, err
	}
	if cfg.production && cfg.roles["gateway"] {
		if !configured["admission-max-ready"] && !configured["admission-cluster-max-ready"] {
			cfg.admissionClusterMaxReady = defaultProdAdmissionClusterMaxReady
		}
		if !configured["admission-max-active-per-user"] && !configured["admission-cluster-max-active-per-user"] {
			cfg.admissionClusterMaxActivePerUser = defaultProdAdmissionClusterMaxActivePerUser
		}
		if !configured["admission-max-wait"] && !configured["admission-resume-wait"] {
			cfg.admissionMaxWait = defaultProdAdmissionMaxWait
		}
		if !configured["gateway-max-user-streams"] {
			cfg.gatewayMaxUserStreams = defaultProdGatewayMaxUserStreams
		}
	}
	if cfg.admissionMaxActivePerUser < 0 || cfg.admissionClusterMaxActivePerUser < 0 {
		return nil, errors.New("-admission-max-active-per-user and -admission-cluster-max-active-per-user must be non-negative")
	}
	if cfg.admissionMaxReady < 0 || cfg.admissionClusterMaxReady < 0 {
		return nil, errors.New("-admission-max-ready and -admission-cluster-max-ready must be non-negative")
	}
	if cfg.admissionMaxActivePerUser > 0 && cfg.admissionClusterMaxActivePerUser > 0 {
		return nil, errors.New("cannot set both -admission-max-active-per-user and -admission-cluster-max-active-per-user")
	}
	if cfg.admissionMaxReady > 0 && cfg.admissionClusterMaxReady > 0 {
		return nil, errors.New("cannot set both -admission-max-ready and -admission-cluster-max-ready")
	}
	if cfg.admissionMaxWait < 0 || cfg.admissionResumeWait < 0 || cfg.admissionResumeWait > 0 && cfg.admissionResumeWait >= cfg.admissionMaxWait {
		return nil, errors.New("-admission-max-wait must be non-negative and -admission-resume-wait must be zero or below the maximum")
	}
	if cfg.callPlaybackGrace < 0 {
		return nil, fmt.Errorf("call-playback-grace must be non-negative")
	}
	if cfg.allowRelay != "" && cfg.relayPolicyURL != "" {
		return nil, errors.New("cannot set both -allow-relay and -relay-policy-url")
	}
	if cfg.allowRelay != "" {
		if _, err := parseAllowRelay(cfg.allowRelay); err != nil {
			return nil, err
		}
	}
	if cfg.roles["adapter"] && len(cfg.roles) == 1 && (cfg.kernelApprovalKeys != "" || cfg.kernelExecutionKeys != "" || cfg.kernelStepKeys != "") {
		return nil, errors.New("standalone adapter forbids -kernel-approval-keys, -kernel-execution-keys and -kernel-step-keys")
	}
	if cfg.a2aConfig != "" && !cfg.roles["adapter"] {
		return nil, errors.New("-a2a-config requires adapter role")
	}
	if cfg.a2aAdapterURL != "" {
		if !cfg.roles["worker"] {
			return nil, errors.New("-a2a-adapter-url requires worker role")
		}
		if !validA2AURL(cfg.a2aAdapterURL, cfg.production) {
			return nil, errors.New("invalid -a2a-adapter-url (HTTPS required in production)")
		}
	}
	if cfg.production {
		if err := cfg.validateProduction(); err != nil {
			return nil, err
		}
	}
	// 纯 A2A 适配器不装配内核存储、Worker 或沙箱。
	if len(cfg.roles) == 1 && cfg.a2aConfig != "" {
		return &cfg, nil
	}
	if err := cfg.configureRuntime(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (cfg *serveConfig) validateProductionDispatch() error {
	needsKeys := cfg.roles["gateway"] || cfg.roles["worker"] || cfg.roles["sandbox"]
	switch {
	case cfg.a2aConfig != "" && (cfg.roles["worker"] || cfg.roles["gateway"]):
		return errors.New("-production forbids -a2a-config with gateway or worker")
	case cfg.adapterURL != "" && !validA2AURL(cfg.adapterURL, true):
		return errors.New("-production requires an HTTPS -adapter-url")
	case cfg.executionCheckURL != "" && !validA2AURL(cfg.executionCheckURL, true):
		return errors.New("-production requires an HTTPS -execution-check-url")
	case cfg.pushWebhookURL != "" && (!validA2AURL(cfg.pushWebhookURL, true) || strings.TrimSpace(os.Getenv("YANSHI_PUSH_WEBHOOK_SECRET")) == ""):
		return errors.New("-production requires an HTTPS -push-webhook-url and YANSHI_PUSH_WEBHOOK_SECRET")
	case cfg.wakeWebhookURL != "" && (!validA2AURL(cfg.wakeWebhookURL, true) || strings.TrimSpace(os.Getenv("YANSHI_WAKE_WEBHOOK_SECRET")) == ""):
		return errors.New("-production requires an HTTPS -wake-webhook-url and YANSHI_WAKE_WEBHOOK_SECRET")
	case cfg.relayPolicyURL != "" && !validA2AURL(cfg.relayPolicyURL, true):
		return errors.New("-production requires an HTTPS -relay-policy-url")
	case cfg.faultsOn:
		return errors.New("-production forbids -faults")
	case cfg.consoleOn:
		return errors.New("-production forbids -console")
	case cfg.insecureRemote:
		return errors.New("-production forbids -insecure-remote")
	case needsKeys && strings.TrimSpace(cfg.kernelApprovalKeys) == "":
		return errors.New("-production requires -kernel-approval-keys")
	case needsKeys && strings.TrimSpace(cfg.kernelExecutionKeys) == "":
		return errors.New("-production requires -kernel-execution-keys")
	}
	for _, raw := range splitTrimmed(cfg.disclosureHookURL) {
		if !validA2AURL(raw, true) {
			return errors.New("-production requires HTTPS URLs for -disclosure-hook-url")
		}
	}
	if cfg.adapterEndpoints != "" {
		endpoints, err := parseAdapterEndpoints(cfg.adapterEndpoints)
		if err != nil {
			return err
		}
		for id, rawURL := range endpoints {
			if !validA2AURL(rawURL, true) {
				return errors.New("-production requires HTTPS for all -adapter-endpoints")
			}
			if adapterEndpointToken(id) == "" {
				return errors.New("-production requires an adapter token for each of the -adapter-endpoints")
			}
		}
	}
	return nil
}

func (cfg *serveConfig) configureRuntime() error {
	if err := cfg.sbx.Validate(); err != nil {
		return err
	}
	if cfg.blobKind != "fs" && cfg.blobKind != "s3" {
		return errors.New("unknown -blob store (fs | s3)")
	}
	if cfg.shards != "" && cfg.storageKind != "postgres" {
		return errors.New("-shards requires -storage postgres")
	}
	if cfg.s3IAMAuth && (strings.TrimSpace(os.Getenv("YANSHI_S3_ACCESS_KEY")) != "") != (strings.TrimSpace(os.Getenv("YANSHI_S3_SECRET_KEY")) != "") {
		return errors.New("-s3-iam-auth forbids partial static S3 credentials")
	}
	if cfg.adapterEndpoints != "" {
		if _, err := parseAdapterEndpoints(cfg.adapterEndpoints); err != nil {
			return err
		}
	}
	return cfg.configureWorkers()
}

func (cfg *serveConfig) configureWorkers() error {
	if cfg.workerBusinessLines != "" {
		cfg.workerLines = strings.Split(cfg.workerBusinessLines, ",")
		for i, line := range cfg.workerLines {
			cfg.workerLines[i] = strings.TrimSpace(line)
			if cfg.workerLines[i] == "" {
				return fmt.Errorf("-worker-business-lines: empty business line")
			}
		}
	}
	if !cfg.roles["worker"] {
		cfg.workers, cfg.interactiveWorkers = 0, 0
	}
	if cfg.workers < 0 {
		return errors.New("-workers must be non-negative")
	}
	switch cfg.workerPool {
	case "interactive":
		cfg.interactiveWorkers = cfg.workers
	case "any":
		cfg.interactiveWorkers = 0
	case "mixed":
		if cfg.interactiveWorkers < 0 {
			cfg.interactiveWorkers = cfg.workers / 4
		}
		if cfg.workers > 0 && cfg.interactiveWorkers >= cfg.workers {
			return fmt.Errorf("-interactive-workers must leave at least one worker for long runs (got %d of %d); use -worker-pool interactive for a dedicated interactive pool", cfg.interactiveWorkers, cfg.workers)
		}
	default:
		return errors.New("unknown -worker-pool (mixed | interactive | any)")
	}
	return nil
}

// validateProduction 在任何存储连接与迁移前拦截开发默认值。
func (cfg *serveConfig) validateProduction() error {
	if err := cfg.validateProductionDispatch(); err != nil {
		return err
	}
	if len(cfg.roles) == 1 && cfg.a2aConfig != "" {
		return nil
	}
	switch {
	case cfg.authMode != "jwt":
		return errors.New("-production requires -auth=jwt")
	case cfg.storageKind != "postgres":
		return errors.New("-production requires -storage=postgres")
	case cfg.shards == "" && (cfg.dsn == devPGDSN || strings.TrimSpace(cfg.dsn) == ""):
		return errors.New("-production requires -shards or a deployment -pg-dsn")
	case cfg.migrate:
		return errors.New("-production requires -migrate=false and a separate migrate job")
	case cfg.blobKind != "s3":
		return errors.New("-production requires -blob=s3")
	case !cfg.s3SSL:
		return errors.New("-production requires -s3-ssl=true")
	}
	if err := cfg.validateProductionModeration(); err != nil {
		return err
	}
	var required []string
	if !cfg.s3IAMAuth {
		required = append(required, "YANSHI_S3_ACCESS_KEY", "YANSHI_S3_SECRET_KEY")
	}
	if cfg.peerAddr != "" && cfg.peerAddr != "off" && !loopback(cfg.peerAddr) {
		required = append(required, "YANSHI_PEER_TOKEN")
	}
	for _, name := range required {
		if strings.TrimSpace(os.Getenv(name)) == "" {
			return fmt.Errorf("-production requires %s", name)
		}
	}
	return cfg.sbx.ValidateProduction()
}

func (cfg *serveConfig) validateProductionModeration() error {
	kinds := splitTrimmed(cfg.moderationKind)
	if len(kinds) == 0 {
		return errors.New("-production requires -moderation=http without mock or disabled fallback")
	}
	if len(kinds) == 1 && kinds[0] == "none" && cfg.allowUnmoderatedProd {
		return nil
	}
	for _, k := range kinds {
		if k != "http" {
			return errors.New("-production requires -moderation=http without mock or disabled fallback")
		}
	}
	urls := splitTrimmed(cfg.moderationURL)
	if len(urls) == 0 {
		return errors.New("-production requires -moderation-url or YANSHI_MODERATION_URL")
	}
	for _, raw := range urls {
		if u, err := url.Parse(raw); err != nil || u.Scheme != "https" || u.Hostname() == "" {
			return errors.New("-production requires an HTTPS URL for -moderation-url or YANSHI_MODERATION_URL")
		}
	}
	return nil
}

func splitTrimmed(raw string) []string {
	var out []string
	for _, p := range strings.Split(raw, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func validA2AURL(raw string, httpsOnly bool) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Hostname() != "" && u.User == nil && !strings.ContainsAny(raw, "?#\\") &&
		(u.Scheme == "https" || !httpsOnly && u.Scheme == "http")
}
