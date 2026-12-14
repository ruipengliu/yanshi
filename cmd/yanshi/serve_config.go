package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"yanshi/internal/agent/oneshot"
	"yanshi/internal/app"
	"yanshi/internal/commandconfig"
	"yanshi/internal/extloop"
	"yanshi/internal/model"
	"yanshi/internal/runtime"
)

// allRoles 是 serve 的全部角色；单进程部署承担全部角色。
var allRoles = []string{"gateway", "worker", "sandbox", "janitor", "adapter", "l1"}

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
			return nil, fmt.Errorf("unknown role %q (%s | all)", r, strings.Join(allRoles, " | "))
		}
		roles[r] = true
	}
	return roles, nil
}

// serveConfig 保存进程参数。解析和校验在打开数据库、迁移与启动后台任务前完成。
type serveConfig struct {
	production                                      bool
	shards, addr, rolesFlag, agentDirs, oneshotDirs string
	benchUnreserved                                 bool
	oneshotMax, loopModelMax                        int
	oneshotWait, oneshotDeadline                    time.Duration

	workers, interactiveWorkers     int
	workerPool, workerBusinessLines string
	drainTimeout                    time.Duration
	logFormat                       string
	trace                           bool

	storageKind, dsn, listenDSN string
	notifyShards                int
	migrate                     bool

	mcpDir, l1Addr, kernelURL, kernelApprovalKeys, kernelStepKeys, bridgeURL string
	adapterAddr, a2aConfig, adapterURL, loopsDir, embedModel                 string

	controllers                             int
	blobKind, blobDir, s3Endpoint, s3Bucket string
	s3SSL                                   bool
	peerAddr, peerAdvertise                 string
	leaseTTL                                time.Duration

	authMode, outboxTokenFile, sessionKeySecretFile                          string
	insecureRemote                                                           bool
	blDir, audience, pricing, moderationKind, moderationURL, moderationTerms string
	moderationTimeout                                                        time.Duration
	injectionCheck                                                           string
	admissionMaxWait, admissionResumeWait                                    time.Duration
	faultsOn                                                                 bool
	usageRetention, backgroundGrace, backgroundTimeout, callPlaybackGrace    time.Duration

	providersPath    string
	sbx              *commandconfig.SandboxFlags
	roles            map[string]bool
	workerLines      []string
	modelLimits      model.Limits
	modelLimitSpecs  multiFlag
	minBackgroundSet bool

	entryARolloutFlags, textFlags, readFlags commandconfig.Pairs
	entryARollout, textRollout, readRollout  app.EntryARollout
}

func parseServeConfig(args []string) (*serveConfig, error) {
	var cfg serveConfig
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	fs.BoolVar(&cfg.production, "production", false, "启用生产部署配置检查，在连接存储和启动工作进程前拒绝开发配置")
	fs.StringVar(&cfg.shards, "shards", os.Getenv("YANSHI_SHARDS"), "所有角色共用的分片部署配置 JSON（要求 storage=postgres）")
	fs.StringVar(&cfg.addr, "addr", "127.0.0.1:8080", "HTTP 监听地址")
	fs.StringVar(&cfg.rolesFlag, "roles", strings.Join(allRoles, ","), "本进程承担的角色（docs/operations/deployment.md）：gateway（HTTP API、Connection、Call）、worker、sandbox（沙箱控制器）、janitor、adapter、l1；全部角色等价于单进程部署")
	fs.StringVar(&cfg.agentDirs, "agents", "agents", "AgentDef 目录，多个目录以逗号分隔")
	fs.StringVar(&cfg.oneshotDirs, "oneshots", "oneshots", "单次调用声明目录，多个目录以逗号分隔；没有声明时不提供接口")
	fs.BoolVar(&cfg.benchUnreserved, "bench-oneshot-unreserved", false, "仅压测：允许 bench 单次调用占满模型并发；需 YANSHI_BENCH_TTFT=1、memory 存储")
	fs.IntVar(&cfg.oneshotMax, "oneshot-concurrency", oneshot.DefaultMax, "单次调用合计并发上限，须小于受限的模型并发上限")
	fs.IntVar(&cfg.loopModelMax, "loop-model-concurrency", extloop.DefaultEndpointMax,
		"外部循环经内核模型端点调用的合计并发上限，须小于受限的模型并发上限（ADR-0063）")
	fs.DurationVar(&cfg.oneshotWait, "oneshot-wait", oneshot.DefaultWait, "单次调用每层并发名额的最长等待")
	fs.DurationVar(&cfg.oneshotDeadline, "oneshot-deadline", oneshot.DefaultDeadline, "单次调用总时限，含排队、审核与修复调用")
	fs.IntVar(&cfg.workers, "workers", 4, "Worker 数量")
	fs.IntVar(&cfg.interactiveWorkers, "interactive-workers", -1, "其中只认领交互工作的 Worker 数（ADR-0029）：长任务占满其余 Worker 时问答仍有 Worker 可用；默认为 Worker 数的四分之一")
	fs.StringVar(&cfg.workerPool, "worker-pool", "mixed", "本进程 Worker 的池（ADR-0029）：mixed（按 -interactive-workers 划分）| interactive（全部只认领交互工作，长任务移交给其他进程）| any（全部认领任意工作）")
	fs.StringVar(&cfg.workerBusinessLines, "worker-business-lines", "", "本进程全部 Worker 认领的业务线，逗号分隔；为空时不限")
	fs.DurationVar(&cfg.drainTimeout, "drain-timeout", 20*time.Second, "优雅停机时等待进行中的这一步（如模型调用）完成的上限，之后移交 Run；应小于编排系统的终止宽限期")
	fs.StringVar(&cfg.logFormat, "log-format", "text", "stderr 日志格式：text | json")
	fs.BoolVar(&cfg.trace, "trace", false, "记录 Run 主链的追踪记录（ADR-0065）")
	fs.StringVar(&cfg.storageKind, "storage", "memory", "存储：memory | postgres")
	fs.StringVar(&cfg.dsn, "pg-dsn", commandconfig.EnvOr("YANSHI_PG_DSN", devPGDSN), "PostgreSQL 地址（storage=postgres）；可以是 PgBouncer 的事务池")
	fs.StringVar(&cfg.listenDSN, "pg-listen-dsn", os.Getenv("YANSHI_PG_LISTEN_DSN"), "直连 PostgreSQL 的地址，用于 LISTEN 与迁移锁；-pg-dsn 经事务池时必须设置，为空时与 -pg-dsn 共用")
	fs.IntVar(&cfg.notifyShards, "notify-shards", 1, "PostgreSQL 通知的分片数（ADR-0028）：进程只 LISTEN 有订阅者的分片频道；所有进程须一致")
	fs.BoolVar(&cfg.migrate, "migrate", true, "启动时应用 PostgreSQL 迁移；生产中由 yanshi migrate 任务执行，serve 置 false 时只检查迁移都已应用")
	cfg.sbx = commandconfig.AddSandboxFlags(fs)
	fs.Var(&cfg.readFlags, "entry-a-unified-read", "新会话只读工具统一提交比例（业务线=0–100，可重复）")
	fs.Var(&cfg.textFlags, "entry-a-unified-text", "新会话纯文本统一提交比例（业务线=0–100，可重复）")
	fs.Var(&cfg.entryARolloutFlags, "entry-a-rollout", "按业务线登记新建 Session 标准循环比例（业务线=0–100，可重复）")

	fs.StringVar(&cfg.mcpDir, "mcp", "mcp", "远程 MCP Server 登记目录（docs/guides/configuration.md）；不存在时不启用")
	fs.StringVar(&cfg.l1Addr, "l1-addr", "", "L1 决策监听地址；纯 L1 默认 127.0.0.1:8082，非回环需要 YANSHI_L1_TOKEN")
	fs.StringVar(&cfg.kernelURL, "kernel-url", os.Getenv("YANSHI_KERNEL_URL"), "L1 调用内核模型端点的根地址")
	fs.StringVar(&cfg.kernelApprovalKeys, "kernel-approval-keys", "", "审批密钥目录 <business_line>[@<kid>].pem，网关每域一把 PKCS#8 私钥，独立 Worker 仅加载 PKIX 公钥")
	fs.StringVar(&cfg.kernelStepKeys, "kernel-step-keys", "", "步令牌密钥目录 <business_line>[@<kid>].pem，网关和 Worker 每域一把 PKCS#8 私钥，可并存 PKIX 公钥")
	fs.StringVar(&cfg.bridgeURL, "l1-bridge-url", "", "L1 外部循环登记的根地址")
	fs.StringVar(&cfg.adapterAddr, "adapter-addr", "", "Adapter 的内部 HTTP 监听地址；没有 Worker 时默认 127.0.0.1:8081，非回环地址需要 YANSHI_ADAPTER_TOKEN")
	fs.StringVar(&cfg.a2aConfig, "a2a-config", "", "A2A 出站登记 JSON 文件，仅由 Adapter 角色读取")
	fs.StringVar(&cfg.adapterURL, "adapter-url", os.Getenv("YANSHI_ADAPTER_URL"), "没有 Adapter 角色的 Worker 访问的内部 Adapter URL")
	fs.StringVar(&cfg.loopsDir, "loops", "loops", "外部循环登记目录（ADR-0062）；不存在时不启用")
	fs.StringVar(&cfg.embedModel, "embedding-model", os.Getenv("YANSHI_EMBEDDING_MODEL"), "Memory 检索用的嵌入模型（provider/model，如 ark/doubao-embedding-vision-251215）；为空时按文本相似度检索")
	fs.IntVar(&cfg.controllers, "sandbox-controllers", 2, "沙箱控制器数量")
	fs.StringVar(&cfg.blobKind, "blob", "fs", "工件内容存储：fs | s3")
	fs.StringVar(&cfg.blobDir, "blob-dir", "data/artifacts", "工件目录（blob=fs）")
	fs.StringVar(&cfg.s3Endpoint, "s3-endpoint", commandconfig.EnvOr("YANSHI_S3_ENDPOINT", "127.0.0.1:58333"), "S3 地址 host:port（blob=s3）")
	fs.StringVar(&cfg.s3Bucket, "s3-bucket", commandconfig.EnvOr("YANSHI_S3_BUCKET", "yanshi-artifacts"), "S3 桶")
	fs.BoolVar(&cfg.s3SSL, "s3-ssl", false, "S3 使用 HTTPS")
	fs.StringVar(&cfg.peerAddr, "peer-addr", "", "内部监听地址：其他进程从这里拉取实时增量（ADR-0013），Prometheus 从 /metrics 抓取指标；storage=postgres 时默认 127.0.0.1:0，off 表示关闭")
	fs.StringVar(&cfg.peerAdvertise, "peer-advertise", "", "其他进程访问本进程内部地址所用的 URL，如 http://$POD_IP:7070；默认取监听地址")
	fs.DurationVar(&cfg.leaseTTL, "lease-ttl", 10*time.Second, "工作队列租约时长：进程崩溃后，其进行中的 Run 约在此时长后被接管（心跳为其 1/3）")
	fs.StringVar(&cfg.authMode, "auth", "none", "鉴权：none（信任自报身份，仅允许监听回环地址）| jwt（业务线签发的令牌，docs/guides/api.md）")
	fs.StringVar(&cfg.outboxTokenFile, "outbox-v2-keys", os.Getenv("YANSHI_OUTBOX_V2_KEYS"), "出站流 v2 共享密钥环 JSON 文件")
	fs.StringVar(&cfg.sessionKeySecretFile, "session-key-secret-file", "", "建会话幂等密钥文件（至少 32 字节）；为空时读取 YANSHI_SESSION_KEY_SECRET")
	fs.BoolVar(&cfg.insecureRemote, "insecure-remote", false, "允许 -auth none 监听非回环地址（局域网调试）：同一网络中的任何人都能冒充任意用户、读写任意 Session。不得用于生产")
	fs.StringVar(&cfg.blDir, "businesslines", "businesslines", "业务线公钥配置目录（auth=jwt；yanshi keygen 生成开发配置）")
	fs.StringVar(&cfg.audience, "auth-audience", "yanshi", "本部署的标识，令牌的 aud 须包含它")
	fs.StringVar(&cfg.pricing, "pricing", "pricing.yaml", "价格表（docs/guides/configuration.md）；不存在时用量只计 token、不折算金额")
	fs.StringVar(&cfg.moderationKind, "moderation", "mock", "内容安全提供商（docs/guides/configuration.md）：mock（关键词，仅开发测试；上线前须接入真实提供商）| http（Webhook，配合 -moderation-url 或 YANSHI_MODERATION_URL）| none；逗号分隔为容灾链，如 http,mock")
	fs.StringVar(&cfg.moderationURL, "moderation-url", os.Getenv("YANSHI_MODERATION_URL"), "-moderation 包含 http 时的审核 Webhook 地址")
	fs.StringVar(&cfg.moderationTerms, "moderation-terms", "", "mock 提供商的关键词文件（每行一个）；默认只含测试标记词")
	fs.DurationVar(&cfg.moderationTimeout, "moderation-timeout", 3*time.Second, "-moderation 为容灾链（逗号分隔）时，每个提供商的时限：超时或出错才改问下一个")
	fs.StringVar(&cfg.injectionCheck, "injection-check", "off", "以影子模式判断外部调用结果是否含提示注入（ADR-0030）：off | rules | <provider/model>（返回 logprobs 的自托管小模型，置信度不足时退回规则）；只记录 DecisionMade，不影响执行")
	fs.DurationVar(&cfg.admissionMaxWait, "admission-max-wait", 0, "Submit 准入：业务线中等得最久的交互工作超过它时拒绝新 Run（503 与 Retry-After），0 表示不启用；阈值依据 yanshi_queue_wait_seconds 的线上分布确定")
	fs.DurationVar(&cfg.admissionResumeWait, "admission-resume-wait", 0, "Submit 准入的恢复阈值：等待回落到它以下才重新接受新 Run，默认为 -admission-max-wait 的一半")
	fs.BoolVar(&cfg.faultsOn, "faults", false, "调试部署：开启服务端故障注入与 /v1/debug/* 接口（调试控制台，ADR-0033）。只用于开发与测试，不得用于生产")
	fs.DurationVar(&cfg.usageRetention, "usage-retention", 400*24*time.Hour, "用量记录的保留期")
	fs.DurationVar(&cfg.backgroundGrace, "background-grace", runtime.DefaultBackgroundGrace, "调用离线设备时，设备离线超过它就把调用转入后台、Run 不再等待（ADR-0035）；负数表示不转后台，Run 挂起到调用的截止时间")
	fs.DurationVar(&cfg.backgroundTimeout, "background-timeout", runtime.DefaultBackgroundTimeout, "后台设备调用等待结果的时限，到期撤回投递并报告结果未知（ADR-0035）")
	fs.DurationVar(&cfg.callPlaybackGrace, "call-playback-grace", 0, "通话预计播放结束时留给排队与传输的宽限，0 使用默认 1 秒")
	fs.StringVar(&cfg.providersPath, "providers", "", "附加 OpenAI 兼容模型提供商的 YAML 配置文件")
	cfg.modelLimits = commandconfig.DefaultModelLimits
	fs.DurationVar(&cfg.modelLimits.Timeout, "model-timeout", cfg.modelLimits.Timeout, "一次模型调用的时限（不含排队与重试等待）")
	fs.DurationVar(&cfg.modelLimits.Deadline, "model-deadline", cfg.modelLimits.Deadline, "一次模型调用的总时限：在准入处排队、每次尝试与重试前的等待都计入；0 表示不限")
	fs.IntVar(&cfg.modelLimits.Retries, "model-retries", cfg.modelLimits.Retries, "模型调用暂时性失败（限流、服务端错误、连接中断）的重试次数；已输出内容后不重试")
	fs.IntVar(&cfg.modelLimits.MaxConcurrency, "model-concurrency", 0, "本进程对每个模型提供商的并发调用上限，0 表示不限；排队时交互调用优先（ADR-0029）")
	fs.IntVar(&cfg.modelLimits.MinBackground, "model-min-background", 0, "后台 Run 的最低在途份额，默认 ceil(model-concurrency/8)，不限并发时为 0；须小于总并发，只在释放时回填")
	fs.Float64Var(&cfg.modelLimits.RPS, "model-rps", 0, "本进程对每个模型提供商每秒发起调用的上限，0 表示不限")
	fs.Var(&cfg.modelLimitSpecs, "model-limit", "覆盖指定提供商的准入参数，格式 provider:key=value[,key=value...]（可重复）；键为 concurrency、min-background、rps")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() != 0 {
		return nil, errors.New("unexpected argument: serve accepts flags only")
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "model-min-background" {
			cfg.minBackgroundSet = true
		}
	})
	if cfg.callPlaybackGrace < 0 {
		return nil, fmt.Errorf("call-playback-grace must be non-negative")
	}
	var err error
	cfg.roles, err = parseRoles(cfg.rolesFlag)
	if err != nil {
		return nil, err
	}
	if cfg.a2aConfig != "" && !cfg.roles["adapter"] {
		return nil, errors.New("-a2a-config requires adapter role")
	}
	if cfg.production {
		switch {
		case cfg.faultsOn:
			return nil, errors.New("-production forbids -faults")
		case cfg.insecureRemote:
			return nil, errors.New("-production forbids -insecure-remote")
		case cfg.benchUnreserved:
			return nil, errors.New("-production forbids -bench-oneshot-unreserved")
		}
	}
	// 独立 L1 与纯 A2A 适配器不装配内核存储、Worker 或沙箱。
	if len(cfg.roles) == 1 && (cfg.roles["l1"] || cfg.a2aConfig != "") {
		return &cfg, nil
	}
	if err := cfg.configureRuntime(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (cfg *serveConfig) configureRuntime() error {
	if err := cfg.sbx.Validate(); err != nil {
		return err
	}
	if cfg.production {
		if err := cfg.validateProduction(); err != nil {
			return err
		}
	}
	if cfg.blobKind != "fs" && cfg.blobKind != "s3" {
		return fmt.Errorf("unknown blob store %q (fs | s3)", cfg.blobKind)
	}
	if cfg.shards != "" && cfg.storageKind != "postgres" {
		return errors.New("-shards requires -storage postgres")
	}
	var err error
	cfg.readRollout, err = app.ParseEntryARollout(cfg.readFlags)
	if err != nil {
		return err
	}
	cfg.textRollout, err = app.ParseEntryARollout(cfg.textFlags)
	if err != nil {
		return err
	}
	cfg.entryARollout, err = app.ParseEntryARollout(cfg.entryARolloutFlags)
	if err != nil {
		return err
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
	case "interactive": // 交互池的进程：长任务由其他进程（-worker-pool any）的 Worker 承接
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
		return fmt.Errorf("unknown -worker-pool %q (mixed | interactive | any)", cfg.workerPool)
	}
	return nil
}

// validateProduction 在任何存储连接与迁移前拦截开发默认值。外部服务可用性由部署验收确认。
func (cfg *serveConfig) validateProduction() error {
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
	case cfg.moderationKind != "http":
		return errors.New("-production requires -moderation=http without mock or disabled fallback")
	case strings.TrimSpace(cfg.moderationURL) == "":
		return errors.New("-production requires -moderation-url or YANSHI_MODERATION_URL")
	}
	required := []string{"YANSHI_S3_ACCESS_KEY", "YANSHI_S3_SECRET_KEY"}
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
