package app

import (
	"context"
	"log/slog"
	"maps"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/callhistory"
	l1capture "yanshi/internal/agent/capture"
	"yanshi/internal/agent/card"
	l1memory "yanshi/internal/agent/memory"
	"yanshi/internal/agent/oneshot"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/app/memorycompat"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/call"
	"yanshi/internal/capability"
	"yanshi/internal/capture"
	"yanshi/internal/clock"
	"yanshi/internal/decision"
	"yanshi/internal/delegation"
	"yanshi/internal/effect"
	"yanshi/internal/extloop"
	"yanshi/internal/faults"
	"yanshi/internal/feed"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/live"
	"yanshi/internal/model"
	"yanshi/internal/modelgw"
	"yanshi/internal/moderation"
	"yanshi/internal/node"
	"yanshi/internal/notify"
	"yanshi/internal/oneshotapi"
	"yanshi/internal/policy"
	"yanshi/internal/realtime"
	"yanshi/internal/runtime"
	"yanshi/internal/sandbox"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/speech"
	"yanshi/internal/summary"
	"yanshi/internal/tracing"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
)

// DefinitionAccess 提供各入口所需的定义访问检查。
type DefinitionAccess interface {
	service.AgentAccess
	modelgw.OperationAccess
}

// Options 是装配核心对象图所需的、存储之外的全部输入：时钟与 ID、模型与各项策略。serve 从命令行参数解析出它们，
// 模拟测试、评测与 e2e 测试给出各自的替身。可失败的工作（打开存储、加载 MCP 服务器、解析参数）都在调用方完成后再
// 传入，因此 NewCore 不返回错误。
type Options struct {
	// AcceptRelay 由平台逐目的端准入非敏感的委托转述。其余标签、权限交集与审批要求仍须满足。
	AcceptRelay func(businessLine, destination string) bool
	// ManagedCallLimits 按业务线限制每棵执行树的受管能力调用次数。缺省不限制，显式零拒绝所有调用。
	ManagedCallLimits    map[string]int64
	CaptureRenderer      capture.PageRenderer
	DisclosureHooks      []policy.RiskHook
	DisableInputBackfill bool
	Revocations          summary.RevocationChecker
	KernelKeys           *auth.KernelKeyring
	ExecutionTransaction service.ExecutionTransaction
	EffectApproval       effect.Approval
	ResolveEffect        service.EffectPolicyResolver
	EffectAdapters       map[string]effect.AdapterClient
	ApprovalFields       map[string]func(*v1.EffectIntent) ([]string, error)
	// ExecutionTarget 提供部署配置中已授权能力的默认目的端与资源，可返回两个空串表示无默认值。
	// 提案提交时仍由 ResolveEffect 核对实际目的端、资源和操作范围。
	ExecutionTarget func(ctx context.Context, st *session.State, capabilityID string) (recipient, resource string, err error)
	// 必填：Clock、IDs、Agents、Model、Blobs、NodeAuth。
	Clock clock.Clock
	// IDs 按用途返回 ID 生成器；prefix 是 "id"（Session、Run 与调用）、"mem"（Memory）、"art"（工件）或 "use"（单次调用计量），
	// 随机生成器忽略它，模拟测试用它得到可读的顺序 ID。
	IDs    func(prefix string) ids.Generator
	Agents *agentdef.Registry
	// DefinitionAccess 只用于新建 Session、委托与单次调用；nil 时开放全部定义。
	DefinitionAccess         DefinitionAccess
	EntryARollout            EntryARollout
	UnifiedText, UnifiedRead EntryARollout
	// SessionKeySecret 须在同一单元内的网关间一致；空值禁用带键的创建。
	SessionKeySecret []byte
	// Oneshots 非 nil 时提供单次调用；并发与总时限零值取默认。
	// 同时省略并发与等待时，等待取默认；显式并发配零等待表示只尝试立即获取。
	Oneshots               *oneshot.Registry
	OperationAuth          auth.Verifier
	OneshotMax             int
	OneshotWait            time.Duration
	OneshotDeadline        time.Duration
	OneshotBusinessLineMax map[string]int
	Model                  model.Provider
	Speech                 modelgw.SpeechProvider
	ASRModel, TTSModel     string
	Realtime               *realtime.Gateway
	CallOrchestrator       call.Orchestrator
	SpeechSelector         speech.Selector
	Blobs                  artifact.BlobStore
	// NodeAuth 验证 Node 连接的身份；没有默认值，开发环境须显式给出 node.InsecureDevAuth{}。
	NodeAuth node.Authenticator

	// Local 是进程内 Capability；nil 时为 clock_now 与 show_card。Memory 与 schedule 的能力总是追加。
	Local []capability.Capability
	// SandboxTools 为 true 时登记沙箱工具；是否有控制器执行它们由调用方按进程角色决定（ControllerConfig）。
	SandboxTools bool
	MCP          capability.MCPSource
	// LoopModelMax 是外部循环经内核模型端点调用的合计并发上限，0 取 extloop.DefaultEndpointMax（ADR-0063）。
	LoopModelMax int
	// Loops 解析 AgentDef 指向的外部循环登记（ADR-0062，extloop.Registry）；nil 时这样的 Run 以配置错误失败。
	Loops runtime.Loops
	// ExecutionLoops 解析 protocol: v2 的外部循环登记；nil 且 Loops 为 *extloop.Registry 时自动构建。
	ExecutionLoops runtime.ExecutionLoops
	// DefaultTimeout 用于未声明超时的设备能力；NodeCacheTTL > 0 时缓存每个 EndUser 的 Node 列表（capability.Catalog）。
	DefaultTimeout time.Duration
	NodeCacheTTL   time.Duration
	// BackgroundGrace 与 BackgroundTimeout 是后台调用的宽限期与后台时限（ADR-0035）：调用离线设备时，设备离线超过宽限期
	// 就转入后台，Run 不再等它；后台调用至多等到后台时限。零值取默认（20 秒、24 小时）；BackgroundGrace < 0 时不转后台，
	// 调用离线设备的 Run 挂起到调用的截止时间。
	BackgroundGrace   time.Duration
	BackgroundTimeout time.Duration
	// EndUserGrace 是注销全部清除完成后的屏障宽限期；零值取 24 小时。
	EndUserGrace time.Duration

	// 以下为 nil 或零值时对应功能关闭，与各包自身的约定一致。
	Moderator moderation.Moderator
	// Injector 非 nil 时，在设备目录与内容安全的 seam 上套故障注入包装（ADR-0033）；模型的包装由调用方在注册
	// 提供商时套，因为它按提供商而非按图。
	Injector       *faults.Injector
	InjectionCheck decision.Decider
	Meter          *usage.Meter
	Quotas         *usage.Quotas
	// Pusher 非 nil 时装配提醒（notify.Notifier）。
	Pusher notify.Pusher
	// HealthAllowed 报告业务线是否开启了健康信息（配置 memory.health，表示业务线有取得单独同意的流程，ADR-0022）。
	// 开启的业务线中，还须业务线为 EndUser 登记同意（Stores.Consents）才可用；nil 表示一律未开启。
	HealthAllowed func(businessLine string) bool
	// HealthEveryone 视开启健康信息的业务线中所有 EndUser 都已同意：-auth none 的开发模式与评测没有业务线服务端来登记
	// （ADR-0022第 4 条）。
	HealthEveryone bool
	// IdentityDomain 返回业务线声明的 EndUser 身份域与是否已登记（ADR-0064）；domain 为空表示独占身份域。
	// nil 表示不做身份域检查（-auth none 开发模式、评测与模拟测试）。
	IdentityDomain func(businessLine string) (domain string, known bool)
	Embedder       l1memory.Embedder
	EmbedModel     string
	// Live 是本进程的增量总线，LiveEndpoint 是供其他进程拉取增量的内部地址（ADR-0013）。
	Live         live.Bus
	LiveEndpoint string
	// LeaseTTL 是 Worker 与控制器的租约时长，续约间隔取其 1/3。
	LeaseTTL     time.Duration
	DrainTimeout time.Duration
	Logger       *slog.Logger
	Tracer       *tracing.Tracer
}

// Core 是核心对象图：Event 日志之上、传输层之下的全部平台对象。四个装配点（serve、模拟测试、评测、e2e 测试）
// 都由 NewCore 构造它，跨切面的策略（故障注入、判断、提醒、计量）只在这里接入。
//
// 字段导出是为了让测试替身在构造之后替换：模拟测试把 Service.Nodes 换成会出错的派发、给 Delegator 挂钩子。
// 替换测试依赖时须在启动 Worker 之前完成，避免并发改写已发布的对象图。
type Core struct {
	Stores    Stores
	Store     *session.Store
	Artifacts *artifact.Service
	Hub       *node.Hub
	Memory    *memorycompat.Component
	Catalog   *capability.Catalog
	Delegator *delegation.Delegator
	// Dispatch 是 Worker 的派发链：委托 → 沙箱 → 设备（node.Hub）。
	Dispatch *delegation.Router
	Service  *service.Service
	Oneshots oneshotapi.Caller
	// LoopModels 是外部循环调用模型的端点（ADR-0063）；Loops 是 *extloop.Registry 时装配，否则为 nil。
	LoopModels     *extloop.Endpoint
	ExecutionLoops runtime.ExecutionLoops
	ModelGateway   *modelgw.Gateway
	Calls          *call.Manager
	Speech         *speech.Service
	// EndUserData 与首次注销共用清理入口，宽限期结束前由 Janitor 再清一遍。
	EndUserData []lifecycle.EndUserHolder
	// Notifier 为 nil 表示没有配置推送通道。
	Notifier *notify.Notifier

	opts Options
}

// NewCore 装配核心对象图。
func NewCore(stores Stores, opts Options) *Core {
	opts.ManagedCallLimits = maps.Clone(opts.ManagedCallLimits)
	if opts.EndUserGrace <= 0 {
		opts.EndUserGrace = lifecycle.DefaultEndUserGrace
	}
	if opts.Meter != nil {
		opts.Meter.Deletions = stores.Deletions
	}
	if opts.IDs == nil {
		opts.IDs = func(string) ids.Generator { return ids.Random() }
	}
	c := &Core{Stores: stores, opts: opts}
	c.initPlatform()
	c.initService()
	c.initDisclosure()
	c.initEffects()
	c.registerEndUserData()
	c.initModelGateway()
	c.initExternalLoops()
	c.connectCapabilities()
	return c
}

// WorkerConfig 返回第 id 个 Worker 的配置：pool 与 idle 是按 Worker 不同的两项（交互池与后台池各有一个空闲门控，
// ADR-0029），其余来自对象图。返回值可以在 runtime.New 之前修改。
func (c *Core) WorkerConfig(id string, pool workqueue.Pool, idle *workqueue.IdleGate) runtime.Config {
	renderer := c.opts.CaptureRenderer
	if renderer == nil {
		renderer = l1capture.Renderer{}
	}
	cfg := runtime.Config{
		CaptureRenderer: renderer,
		ID:              id, Store: c.Store, Queue: c.Stores.Queue, Agents: c.opts.Agents, ModelGateway: c.ModelGateway, Loops: c.opts.Loops,
		ExecutionLoops: c.ExecutionLoops, AcceptRelay: c.opts.AcceptRelay,
		ExecutionService: executionServiceAdapter{core: c},
		ExecutionDecider: stdloop.Loop{},
		LocalReadHistory: c.Service.LocalReadHistory,
		HistoryRendering: runtime.HistoryRendering{
			SummaryPrompts: stdloop.SummaryPrompts,
			DeliveredText:  stdloop.DeliveredText,
			CaptureText:    l1capture.CaptureText,
			CardActionText: card.ActionText,
			CallRendering: runtime.CallRendering{Transcript: callhistory.CallTranscriptText, Evidence: callhistory.EvidenceText,
				InputNote: callhistory.FromCallNote, Speaker: callhistory.FromCallSpeaker},
		},
		RecoverCallTools: func(ctx context.Context, st *session.State) (bool, error) {
			return c.Service.RecoverCallTools(ctx, st, "")
		},
		Policy: c.Service.Policy, CurrentCapabilityScope: c.Service.CurrentCapabilityScope,
		Catalog: c.Catalog, Dispatch: c.Dispatch, Delegation: c.Delegator, InjectionCheck: c.opts.InjectionCheck,
		Artifacts: c.Artifacts, Memory: c.Memory.Policy, MemoryAuthority: c.Memory.Authority, SourceWrite: c.Service.SourceWrite, Live: c.opts.Live, LiveEndpoint: c.opts.LiveEndpoint, Logger: c.opts.Logger,
		Tracer:   c.opts.Tracer,
		LeaseTTL: c.opts.LeaseTTL, Heartbeat: c.opts.LeaseTTL / 3, Idle: idle, Pool: pool,
		Meter: c.opts.Meter, Quotas: c.opts.Quotas, Moderator: c.Service.Moderator,
		DrainTimeout: c.opts.DrainTimeout, Faults: c.opts.Injector,
		Schedules: c.Service, Background: c.Service, BackgroundGrace: c.opts.BackgroundGrace, BackgroundTimeout: c.opts.BackgroundTimeout,
	}
	if c.opts.BackgroundGrace >= 0 {
		cfg.Devices = c.Stores.Dir
	}
	if c.Notifier != nil {
		cfg.Notify = c.Notifier
	}
	return cfg
}

// ControllerConfig 返回第 id 个沙箱控制器；provider 随进程角色而变（没有沙箱角色的进程不启动控制器），
// 不属于对象图。返回值可以在 Run 之前修改。
func (c *Core) ControllerConfig(id string, provider sandbox.Provider, idle *workqueue.IdleGate) *sandbox.Controller {
	return &sandbox.Controller{
		ID: id, Queue: c.Stores.SandboxQueue, Hub: c.Hub, Provider: provider,
		Activity: c.Stores.Activity, Ledger: c.Stores.Ledger, Artifacts: c.Artifacts, Clock: c.opts.Clock, Logger: c.opts.Logger,
		Lifecycle: &lifecycle.Guard{Index: c.Stores.Index, Deletions: c.Stores.Deletions}, Idle: idle, Meter: c.opts.Meter,
		LeaseTTL: c.opts.LeaseTTL, Heartbeat: c.opts.LeaseTTL / 3,
		Tracer: c.opts.Tracer,
	}
}

// FeedSource 为网关装配共享读者，使 HTTP、Connection 与 Call 的订阅使用同一追踪配置。
func (c *Core) FeedSource() feed.Source {
	return feed.Source{Log: c.Stores.Log, Live: c.opts.Live, Deletions: c.Stores.Deletions,
		Hub: &feed.Hub{Log: c.Stores.Log, Tracer: c.opts.Tracer}, Tracer: c.opts.Tracer}
}
