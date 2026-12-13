package app

import (
	"context"
	"errors"
	"fmt"
	"google.golang.org/protobuf/proto"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/adapter/a2a"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/askuser"
	"yanshi/internal/agent/bridge"
	"yanshi/internal/agent/callhistory"
	"yanshi/internal/agent/callorch"
	l1capture "yanshi/internal/agent/capture"
	"yanshi/internal/agent/card"
	l1memory "yanshi/internal/agent/memory"
	"yanshi/internal/agent/oneshot"
	"yanshi/internal/agent/readaloud"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/app/memorycompat"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/call"
	"yanshi/internal/call/calltask"
	"yanshi/internal/capability"
	"yanshi/internal/capture"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/decision"
	"yanshi/internal/delegation"
	"yanshi/internal/effect"
	"yanshi/internal/extloop"
	"yanshi/internal/faults"
	"yanshi/internal/feed"
	"yanshi/internal/ids"
	"yanshi/internal/janitor"
	"yanshi/internal/lifecycle"
	"yanshi/internal/live"
	"yanshi/internal/memory"
	"yanshi/internal/model"
	"yanshi/internal/modelgw"
	"yanshi/internal/moderation"
	"yanshi/internal/node"
	"yanshi/internal/notify"
	"yanshi/internal/oneshotapi"
	"yanshi/internal/pg"
	"yanshi/internal/policy"
	"yanshi/internal/realtime"
	"yanshi/internal/revocation"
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
	// （ADR-0022 修订第 4 条）。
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
// 因此 NewCore 不按值捕获任何其他对象的字段，对象之间一律持指针、在调用时解出；事后改字段是安全的。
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
	// 配额、管理接口与注销必须共用缓存，才能使本进程写后立即生效。
	var tiers usage.TierStore
	if stores.Tiers != nil {
		tiers = usage.NewTierCache(stores.Tiers, opts.Clock)
	}
	if opts.Quotas != nil {
		opts.Quotas.Tiers = tiers
	}
	// 同意缓存供普通查询使用，健康信息闸门始终通过权威读绕过缓存。
	var consents consent.Store
	if stores.Consents != nil {
		consents = consent.NewCache(stores.Consents, opts.Clock)
	}
	c := &Core{Stores: stores, opts: opts}
	c.Store = &session.Store{Log: stores.Log, Waking: stores.Waking, IDs: opts.IDs("id"), Clock: opts.Clock,
		Snapshots: stores.Snapshots, Deletions: stores.Deletions, Outbox: stores.Outbox, Interactions: stores.Interactions}
	if opts.ExecutionTransaction == nil {
		opts.ExecutionTransaction = stores.executionTx(c.Store)
	}
	if opts.EffectApproval.Clock == nil {
		opts.EffectApproval.Clock = c.Store.Clock
	}
	if opts.EffectApproval.IDs == nil {
		opts.EffectApproval.IDs = c.Store.IDs
	}
	if opts.EffectApproval.Artifacts == nil {
		opts.EffectApproval.Artifacts = stores.ArtifactMeta
	}
	c.Artifacts = &artifact.Service{Meta: stores.ArtifactMeta, Blobs: opts.Blobs, IDs: opts.IDs("art"), Clock: opts.Clock,
		Deletions: stores.Deletions}
	c.Hub = &node.Hub{Dir: stores.Dir, Inbox: stores.Inbox, Store: c.Store, Auth: opts.NodeAuth, Push: stores.Push,
		Deletions: stores.Deletions, Clock: opts.Clock, Logger: opts.Logger, Tracer: opts.Tracer}
	if opts.Logger != nil {
		c.Hub.Waker = node.LogWaker{Logger: opts.Logger}
	}
	if opts.Pusher != nil {
		// 提醒（ADR-0024）
		c.Notifier = &notify.Notifier{Registry: stores.Push, Presence: stores.Presence, Pusher: opts.Pusher, Clock: opts.Clock,
			Logger: opts.Logger}
	}
	// Memory（ADR-0016）：Agent 通过能力读写，Run 开始时召回。
	c.Memory = memorycompat.New(&memory.Authority{Store: stores.Memories, Grants: stores.Grants, Deletions: stores.Deletions,
		Clock: opts.Clock, IDs: opts.IDs("mem"), IdentityDomain: opts.IdentityDomain},
		&l1memory.Service{Clock: opts.Clock, Embedder: opts.Embedder, EmbedModel: opts.EmbedModel})
	c.Memory.Health = c.healthAllowed
	local := opts.Local
	if local == nil {
		local = []capability.Capability{capability.ClockNow(opts.Clock), card.New(func(ctx context.Context, sid, id string) error {
			_, err := c.Artifacts.Stat(ctx, sid, id)
			return err
		})}
	}
	var dir node.Directory = stores.Dir
	if opts.Injector != nil {
		dir = faults.Directory{Directory: dir, Injector: opts.Injector}
	}
	c.Catalog = &capability.Catalog{
		Local:          capability.NewRegistry(),
		UserTools:      map[string]capability.UserTool{askuser.Capability: askuser.Tool()},
		Nodes:          dir,
		MCP:            opts.MCP,
		Agents:         agentdef.Directory{Registry: opts.Agents, Access: opts.DefinitionAccess},
		DefaultTimeout: opts.DefaultTimeout, NodeCacheTTL: opts.NodeCacheTTL, Clock: opts.Clock,
	}
	if opts.SandboxTools {
		c.Catalog.Sandbox = &capability.SandboxTools{Specs: sandbox.Specs(), NodeID: sandbox.NodeID}
	}
	// 委托（ADR-0031）：Agent 是一种 Capability，派发目标是由调用派生的子 Session。
	c.Delegator = &delegation.Delegator{DeliveredText: stdloop.DeliveredText, Artifacts: c.Artifacts, Logger: opts.Logger, Tracer: opts.Tracer}
	c.Dispatch = &delegation.Router{Next: &sandbox.Router{Hub: c.Hub, Queue: stores.SandboxQueue}, Delegator: c.Delegator}
	moderator := opts.Moderator
	if opts.Injector != nil {
		moderator = faults.Moderator{Next: moderator, Injector: opts.Injector}
	}
	c.Service = &service.Service{InteractionView: service.InteractionView{
		CheckAction: card.CheckAction, ActionText: card.ActionText, RenderAnswer: askuser.RenderAnswer, AttachmentAnswer: askuser.AttachmentAnswer,
	}, Store: c.Store, Agents: opts.Agents, AgentAccess: opts.DefinitionAccess, Nodes: c.Dispatch, Index: stores.Index,
		ProposalReceipts: stores.ProposalReceipts, Effects: stores.Effects, KernelKeys: opts.KernelKeys,
		InputAcceptances: stores.InputAcceptances, Interactions: stores.Interactions, DisableInputBackfill: opts.DisableInputBackfill,
		Summaries: stores.Summaries, Revocations: stores.Revocations, Budgets: stores.Budgets,
		RevocationChecker:    opts.Revocations,
		ExecutionTransaction: opts.ExecutionTransaction, EffectApproval: opts.EffectApproval, ResolveEffect: opts.ResolveEffect,
		Deletions: stores.Deletions, Janitor: stores.JanitorQueue, CallPresence: stores.Presence, Quotas: opts.Quotas, Tiers: tiers, Moderator: moderator, Artifacts: c.Artifacts,
		Consents: consents, HealthEnabled: opts.HealthAllowed, SourceWrite: memory.SourceVerifier{Classify: l1memory.SourceLabels}, SessionKeySecret: opts.SessionKeySecret, SelectCreationVersion: opts.creationVersion, Tracer: opts.Tracer}
	c.Service.ConsentEnabled = func(bl string, kind consent.Kind) bool {
		return kind != l1memory.HealthConsent || c.Service.HealthEnabled != nil && c.Service.HealthEnabled(bl)
	}
	evaluator := &policy.Evaluator{Consents: disclosureConsents{Store: stores.Consents, enabled: c.Service.ConsentEnabled,
		synthetic: func(bl string, kind consent.Kind) bool {
			return opts.HealthEveryone && kind == l1memory.HealthConsent && c.Service.ConsentEnabled(bl, kind)
		}},
		Clock: opts.Clock, Hooks: opts.DisclosureHooks, CheckMemorySource: c.checkMemoryDisclosureSource,
		CheckContext: func(ctx context.Context) error { return pg.CheckPool(ctx, nil) }}
	if stores.ArtifactMeta != nil {
		evaluator.ArtifactBlocked = c.Artifacts.Stat
	}
	c.Service.Policy, c.Delegator.Policy, c.Memory.Disclosure = evaluator, evaluator, evaluator
	c.Service.ApprovalFields = map[string]func(*v1.EffectIntent) ([]string, error){a2a.AdapterID: a2a.ApprovalParams}
	if c.Service.ResolveEffect == nil {
		c.Service.ResolveEffect = c.ResolveEffect
	}
	if opts.AcceptRelay != nil {
		resolve := c.Service.ResolveEffect
		c.Service.ResolveEffect = func(ctx context.Context, st *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
			rules, err := resolve(ctx, st, intent)
			if err != nil {
				return rules, err
			}
			if st.Created.GetParent() != nil && rules.AllowUntrusted && opts.AcceptRelay != nil && opts.AcceptRelay(st.Created.BusinessLine, intent.Recipient) && rules.Capability != nil {
				rules.Capability = proto.CloneOf(rules.Capability)
				rules.Capability.AllowedDataLabels = append(rules.Capability.AllowedDataLabels, policy.UntrustedExternal)
			}
			return rules, nil
		}
	}
	orchestrator := opts.CallOrchestrator
	if orchestrator == nil {
		orchestrator = callorch.Orchestrator{Agents: opts.Agents}
	}
	c.Service.RecoverCallTools = func(ctx context.Context, st *session.State, streamID string) (bool, error) {
		return calltask.Recover(ctx, c.Service, st, streamID, orchestrator)
	}
	if opts.Agents != nil {
		c.Service.CapabilityScope = func(ctx context.Context, st *session.State) ([]*v1.CapabilityVersion, error) {
			return runtime.AvailableCapabilityScope(ctx, c.Catalog, opts.Agents, st)
		}
	}
	if tiers != nil {
		c.EndUserData = append(c.EndUserData, lifecycle.EndUserHolder{Name: "tiers", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Service.Tiers == nil {
				return nil
			}
			return c.Service.Tiers.Delete(ctx, bl, eu)
		}, Invalidate: func(bl, eu string) {
			if cache, ok := c.Service.Tiers.(interface{ Invalidate(string, string) }); ok {
				cache.Invalidate(bl, eu)
			}
		}})
	}
	if consents != nil {
		c.EndUserData = append(c.EndUserData, lifecycle.EndUserHolder{Name: "consents", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Service.Consents == nil {
				return nil
			}
			return c.Service.Consents.DeleteEndUser(ctx, bl, eu)
		}, Invalidate: func(bl, eu string) {
			if cache, ok := c.Service.Consents.(interface{ Invalidate(string, string) }); ok {
				cache.Invalidate(bl, eu)
			}
		}})
	}
	if stores.Revocations != nil {
		c.Service.RevocationChecker = revocation.Checker{Store: stores.Revocations, Deletions: stores.Deletions, Additional: opts.Revocations,
			CheckSource: func(ctx context.Context, bl, eu string, src summary.SourceVersion) (bool, string, error) {
				if src.Kind == "consent" {
					at, err := c.Service.GetAuthoritativeConsent(ctx, bl, eu, consent.Kind(src.ID))
					return err == nil && (at.IsZero() || src.Epoch != uint64(max(0, at.UnixMicro()))), "consent_withdrawn", err
				}
				if src.Kind != "artifact" {
					return false, "", nil
				}
				id, ok := artifact.ParseURI(src.VersionRef)
				if !ok {
					id, ok = artifact.ParseURI(src.ID)
					if !ok {
						id = src.ID
					}
				}
				if !strings.HasPrefix(id, "art_v1_") {
					return false, "", nil
				}
				// 关联撤回行随来源 Session 清除，跨 Session 摘要仍须证实受管工件可读。
				err := c.Artifacts.CheckSource(ctx, id)
				if errors.Is(err, artifact.ErrNotFound) {
					return true, "source_erased", nil
				}
				return false, "", err
			},
		}
		evaluator.Revocations = revocation.Checker{Store: stores.Revocations, Deletions: stores.Deletions, Additional: opts.Revocations,
			CheckSource: c.checkArtifactDisclosureSource}
		c.EndUserData = append(c.EndUserData, lifecycle.EndUserHolder{Name: "revocations", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Service.Revocations == nil {
				return nil
			}
			return c.Service.Revocations.DeleteEndUser(ctx, bl, eu)
		}})
	}
	if stores.Budgets != nil {
		c.EndUserData = append(c.EndUserData, lifecycle.EndUserHolder{Name: "budgets", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Service.Budgets == nil {
				return nil
			}
			return c.Service.Budgets.DeleteEndUser(ctx, bl, eu)
		}})
		if stores.Effects != nil {
			c.Stores.Effects = budgetReconcileEffects{Effects: stores.Effects, holdUnknown: c.Service.HoldUnknownEffectBudget}
			c.Service.Effects = c.Stores.Effects
		}
	}

	c.EndUserData = append(c.EndUserData,
		lifecycle.EndUserHolder{Name: "nodes", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Hub.Dir == nil {
				return nil
			}
			return c.Hub.DeleteEndUser(ctx, bl, eu)
		}},
		lifecycle.EndUserHolder{Name: "memory", Delete: c.Memory.Authority.DeleteEndUser},
		lifecycle.EndUserHolder{Name: "usage", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Stores.Usage == nil {
				return nil
			}
			// 结算保留匿名用量（ADR-0019）。
			return c.Stores.Usage.DeleteEndUser(ctx, bl, eu)
		}},
		lifecycle.EndUserHolder{Name: "push", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Stores.Push == nil {
				return nil
			}
			return c.Stores.Push.DeleteEndUser(ctx, bl, eu)
		}},
	)
	c.Service.EndUserData = func() []lifecycle.EndUserHolder { return c.EndUserData }

	if c.Stores.Effects != nil {
		c.Stores.Effects = disclosureEffects{Effects: c.Stores.Effects, checkRetry: c.Service.AuthorizeEffectRetry}
		c.Service.Effects = c.Stores.Effects
	}
	c.ModelGateway = &modelgw.Gateway{
		Model: opts.Model, Speech: opts.Speech, ASRModel: opts.ASRModel, TTSModel: opts.TTSModel, Realtime: opts.Realtime,
		Clock: opts.Clock, IDs: opts.IDs("use"), Meter: opts.Meter, Quotas: opts.Quotas,
		Deletions: stores.Deletions, RemoteMax: opts.LoopModelMax, Streams: stores.ModelStreams,
	}
	// 启用故障注入时，空的审核后端也可能被包装为非 nil；新合成入口仍须拒绝。
	if opts.Moderator != nil {
		c.ModelGateway.Moderator = moderator
	}
	selector := opts.SpeechSelector
	if selector == nil {
		selector = readaloud.Policy{}
	}
	c.Speech = &speech.Service{DeliveredText: stdloop.DeliveredText, Gateway: c.ModelGateway, Selector: selector, Logger: opts.Logger}
	c.Calls = &call.Manager{Service: c.Service, Gateway: c.ModelGateway, Orchestrator: orchestrator,
		AllowedRealtimeModels: realtimeModelBounds(opts.Agents), Feed: c.FeedSource(), Logger: opts.Logger}
	if opts.Oneshots != nil {
		maxCalls, wait, deadline := opts.OneshotMax, opts.OneshotWait, opts.OneshotDeadline
		if maxCalls == 0 {
			maxCalls = oneshot.DefaultMax
		}
		if opts.OneshotMax == 0 && wait == 0 {
			wait = oneshot.DefaultWait
		}
		if deadline == 0 {
			deadline = oneshot.DefaultDeadline
		}
		issuer := &modelgw.OperationIssuer{
			Gateway: c.ModelGateway, Moderator: moderator, Auth: opts.OperationAuth, Access: opts.DefinitionAccess, SelectVersion: opts.Oneshots.SelectVersion,
			Policies: oneshotPolicies(opts.Oneshots), Max: maxCalls, BusinessLineMax: opts.OneshotBusinessLineMax, Wait: wait, TTL: deadline,
		}
		processor := (&oneshot.Service{Lookup: opts.Oneshots.Get}).Call
		c.Oneshots = oneshotapi.CallerFunc(func(ctx context.Context, req oneshotapi.Request) (*oneshotapi.Result, error) {
			return issuer.Run(ctx, req, processor)
		})
	}
	reg, _ := opts.Loops.(*extloop.Registry)
	if opts.ExecutionLoops != nil {
		c.ExecutionLoops = opts.ExecutionLoops
	} else if reg != nil {
		c.ExecutionLoops = newV2LoopRegistry(reg, opts.Logger)
	}
	if reg != nil || opts.KernelKeys != nil {
		c.LoopModels = &extloop.Endpoint{Agents: opts.Agents, Gateway: c.ModelGateway, IDs: opts.IDs("use"), Logger: opts.Logger, Tracer: opts.Tracer}
		if reg != nil {
			c.LoopModels.Keys = reg.Keys
		}
		if opts.KernelKeys != nil {
			c.LoopModels.AuthorizeExecution = c.executionModelGrant
		}
		if opts.DefinitionAccess != nil {
			c.LoopModels.Access = opts.DefinitionAccess
		}
	}
	local = append(append([]capability.Capability{}, local...), c.Memory.Capabilities()...)
	c.Catalog.Local = capability.NewRegistry(append(local, c.Service.ScheduleCapability())...)
	c.Delegator.Service = c.Service
	// 设备结果经 Service 写入：调用已转入后台时，结果是一条输入（ADR-0035）。
	c.Hub.Results = c.Service
	c.Hub.LateResults = c.Service
	c.Hub.Queue = stores.Queue
	return c
}

// disclosureConsents 对权威读应用已登记的业务线约束。
type disclosureConsents struct {
	consent.Store
	enabled   func(string, consent.Kind) bool
	synthetic func(string, consent.Kind) bool
}

func (s disclosureConsents) Get(ctx context.Context, bl, eu string, kind consent.Kind) (time.Time, error) {
	return s.GetAuthoritative(ctx, bl, eu, kind)
}

func (s disclosureConsents) GetAuthoritative(ctx context.Context, bl, eu string, kind consent.Kind) (time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	if !s.enabled(bl, kind) {
		return time.Time{}, nil
	}
	if s.IsSyntheticConsent(bl, kind) {
		return time.Unix(0, 0), nil
	}
	if s.Store == nil {
		return time.Time{}, nil
	}
	return consent.GetAuthoritative(ctx, s.Store, bl, eu, kind)
}

func (s disclosureConsents) IsSyntheticConsent(bl string, kind consent.Kind) bool {
	return s.synthetic(bl, kind)
}

// healthAllowed 是 Memory 的健康信息闸门（ADR-0022 修订）：业务线开启，且该 EndUser 已同意（或开发模式与评测视为都已同意）。
// 每次披露都经当前 Service 权威复核，撤回须跨进程立即生效。
func (c *Core) healthAllowed(ctx context.Context, businessLine, endUser string) (bool, error) {
	if !c.Service.ConsentEnabled(businessLine, l1memory.HealthConsent) {
		return false, nil
	}
	if c.opts.HealthEveryone {
		return true, nil
	}
	if c.Service.Consents == nil || endUser == "" {
		return false, nil
	}
	if c.Service.Deletions != nil {
		at, err := c.Service.GetAuthoritativeConsent(ctx, businessLine, endUser, l1memory.HealthConsent)
		return err == nil && !at.IsZero(), err
	}
	at, err := consent.GetAuthoritative(ctx, c.Service.Consents, businessLine, endUser, l1memory.HealthConsent)
	if err != nil || at.IsZero() {
		return false, err
	}
	if c.Service.Revocations != nil {
		checker := revocation.Checker{Store: c.Service.Revocations}
		revoked, _, err := checker.IsRevoked(ctx, businessLine, endUser, []summary.SourceVersion{{
			Kind: "consent", ID: string(l1memory.HealthConsent), Epoch: uint64(max(0, at.UnixMicro())),
		}})
		return err == nil && !revoked, err
	}
	return true, nil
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

// Janitor 返回 Janitor：回收已关闭与已删除 Session 的资源，执行各业务线的保留策略（ADR-0015）。
// provider 为 nil 表示本进程没有沙箱，工作区无需销毁。
func (c *Core) Janitor(id string, provider sandbox.Provider, retention map[string]lifecycle.Retention, usageRetention time.Duration) *janitor.Janitor {
	workspaces := sandbox.Workspaces{Queue: c.Stores.SandboxQueue, Provider: provider, Activity: c.Stores.Activity}
	return &janitor.Janitor{
		ContinueIndependent: c.Stores.shards != nil && !c.Stores.shards.deterministic,
		ID:                  id, Queue: c.Stores.JanitorQueue, Outbox: c.Stores.Outbox, Service: c.Service, Store: c.Store, Data: SessionData(c.Stores, workspaces, c.Artifacts), Artifacts: c.Artifacts,
		Workspaces: workspaces, Inbox: c.Stores.Inbox, Nodes: c.Stores.Dir, Ledger: c.Stores.Ledger,
		Queues: map[string]workqueue.Queue{"sessions": c.Stores.Queue, "sandboxes": c.Stores.SandboxQueue, "janitor": c.Stores.JanitorQueue},
		Index:  c.Stores.Index, Deletions: c.Stores.Deletions, Retention: retention, Clock: c.opts.Clock, Logger: c.opts.Logger,
		LeaseTTL: c.opts.LeaseTTL, Usage: c.Stores.Usage, UsageRetention: usageRetention, Presence: c.Stores.Presence,
		EndUserGrace: c.opts.EndUserGrace, EndUserData: c.EndUserData,
		ReapModelStreams: c.ModelGateway.ReapStreams,
	}
}

// budgetReconcileEffects 处理对账器不经适配器证据直接确认未知的路径。
type budgetReconcileEffects struct {
	effect.Effects
	holdUnknown func(context.Context, effect.Key) error
}

func (x budgetReconcileEffects) FinishReconcile(ctx context.Context, key effect.Key, claim int64, next time.Time) (effect.Effect, error) {
	row, err := x.Effects.FinishReconcile(ctx, key, claim, next)
	if err != nil || row.OutcomeKnowledge != effect.Unknown {
		return row, err
	}
	err = x.holdUnknown(context.WithoutCancel(ctx), key)
	if errors.Is(err, service.ErrNotFound) || errors.Is(err, session.ErrGone) || errors.Is(err, usage.ErrBudgetDeleted) {
		err = errors.Join(effect.ErrDeleted, err)
	}
	return row, err
}

func (c *Core) checkArtifactDisclosureSource(ctx context.Context, _, _ string, src summary.SourceVersion) (bool, string, error) {
	if src.Kind != "artifact" {
		return false, "", nil
	}
	if c.Artifacts.Meta == nil {
		return true, "source_erased", nil
	}
	id, ok := artifact.ParseURI(src.VersionRef)
	if !ok {
		id = src.ID
	}
	_, err := c.Artifacts.Lookup(ctx, id)
	if errors.Is(err, artifact.ErrNotFound) {
		return true, "source_erased", nil
	}
	return false, "", err
}

func (c *Core) checkMemoryDisclosureSource(ctx context.Context, bl, eu string, src summary.SourceVersion) (bool, string, error) {
	return c.Memory.Authority.CheckSource(ctx, bl, eu, src)
}

type disclosureEffects struct {
	effect.Effects
	checkRetry func(context.Context, effect.Key) error
}

// 只有明确拒绝才结束重投；权威存储和策略钩子故障保留认领等待接管。
func retryAuthorizationError(err error) error {
	if permanentDisclosureDenial(err) {
		return fmt.Errorf("%w: %s", effect.ErrInvalid, err)
	}
	return err
}

// ErrDenied 也会包装存储故障；并列原因中有任何暂时错误都要保留重试机会。
func permanentDisclosureDenial(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		return len(causes) > 0 && !slices.ContainsFunc(causes, func(cause error) bool { return !permanentDisclosureDenial(cause) })
	}
	if cause := errors.Unwrap(err); cause != nil {
		return permanentDisclosureDenial(cause)
	}
	return err == policy.ErrDenied || err == policy.ErrWithdrawn || err == artifact.ErrNotFound
}

func (x disclosureEffects) MarkDispatchStarted(ctx context.Context, key effect.Key, dispatch effect.Dispatch) (effect.Effect, error) {
	if dispatch.Claim > 0 {
		if err := x.checkRetry(ctx, key); err != nil {
			return effect.Effect{}, retryAuthorizationError(err)
		}
	}
	return x.Effects.MarkDispatchStarted(ctx, key, dispatch)
}

// realtimeModelBounds 按固定版本复制模型引用，Call 准入与 L1 读取的可写定义隔离。
func realtimeModelBounds(registry *agentdef.Registry) func(*v1.AgentRef) []string {
	models := make(map[[2]string]string)
	if registry != nil {
		for _, def := range registry.All() {
			models[[2]string{def.Name, def.Version}] = def.Call.Model
		}
	}
	return func(ref *v1.AgentRef) []string {
		model := models[[2]string{ref.GetName(), ref.GetVersion()}]
		if model == "" {
			return nil
		}
		return []string{model}
	}
}

// oneshotPolicies 由受信装配从旧 YAML 的已校验元数据生成网关策略，沿用各版本的模型与工作类别。
func oneshotPolicies(registry *oneshot.Registry) map[string]map[string]modelgw.OperationPolicy {
	policies := make(map[string]map[string]modelgw.OperationPolicy)
	for _, def := range registry.All() {
		if policies[def.Name] == nil {
			policies[def.Name] = make(map[string]modelgw.OperationPolicy)
		}
		maxCalls := 1
		if def.HasSchema() {
			maxCalls = 2
		}
		policies[def.Name][def.Version] = modelgw.OperationPolicy{
			AllowedModels: []string{def.Model}, Concurrency: def.Concurrency, MaxCalls: maxCalls, WorkClass: def.WorkClass,
			MaxInputChars: def.Input.MaxChars, MaxOutputTokens: def.MaxOutputTokens, ReviewJSON: def.HasSchema(), SystemDigests: def.SystemDigests(),
		}
	}
	return policies
}

// ExecutionOptions 提供远端决策所需的 Agent 版本和已授权的能力摘要。
func (c *Core) ExecutionOptions(ctx context.Context, st *session.State) (service.DecideOptions, error) {
	def, err := c.opts.Agents.Get(st.Agent)
	if err != nil {
		return service.DecideOptions{}, err
	}
	opts := service.DecideOptions{OptionalMeta: map[string]string{
		"agent_name": def.Name, "agent_version": def.Version, "system": def.Instructions,
		"end_user": st.Created.GetEndUser(),
	}}
	if def.Loop == nil {
		opts.AllowedModels = ExecutionModels(def)
	} else {
		opts.AllowedModels = slices.Clone(def.Loop.Models)
		opts.OptionalMeta["entry"] = "bridge"
	}
	opts.Capabilities, err = runtime.ExecutionCapabilities(ctx, c.Catalog, c.opts.Agents, st, def.View(), c.Service.CurrentCapabilityScope)
	if err != nil {
		return service.DecideOptions{}, err
	}
	if target := c.opts.ExecutionTarget; target != nil {
		for _, cap := range opts.Capabilities {
			id := cap.GetCapabilityId()
			recipient, resource, err := target(ctx, st, id)
			if err != nil {
				return service.DecideOptions{}, err
			}
			if (recipient == "") != (resource == "") {
				return service.DecideOptions{}, fmt.Errorf("%w: incomplete execution target for %q", service.ErrExecutionConfiguration, id)
			}
			if recipient != "" {
				opts.OptionalMeta["recipient."+id] = recipient
				opts.OptionalMeta["resource."+id] = resource
			}
		}
	}
	return opts, nil
}

// ExecutionModels 与实际模型网关校验使用同一份 AgentDef。
func ExecutionModels(def *agentdef.Def) []string {
	if def.Loop != nil {
		return slices.Clone(def.Loop.Models)
	}
	out := []string{def.Model}
	if summary := def.Context.SummaryModel; summary != "" && summary != def.Model {
		out = append(out, summary)
	}
	return out
}

func (c *Core) executionModelGrant(ctx context.Context, token string) (extloop.ExecutionModelGrant, error) {
	st, binding, lifetime, err := c.Service.AuthorizeExecutionModel(ctx, token)
	if err != nil {
		return extloop.ExecutionModelGrant{}, err
	}
	def, err := c.opts.Agents.Get(st.Agent)
	if err != nil || (c.opts.DefinitionAccess != nil && !c.opts.DefinitionAccess.AllowsAgent(binding.BusinessLine, st.Agent.GetName())) {
		return extloop.ExecutionModelGrant{}, policy.ErrDenied
	}
	req := st.DisclosureRequest(policy.ExitExternalLoop, binding.BusinessLine+"/model-gateway")
	for _, fact := range st.History {
		req.ArtifactRefs = append(req.ArtifactRefs, session.EventArtifactRefs(fact)...)
	}
	if c.Service.Policy != nil {
		if decision, err := c.Service.Policy.AuthorizeDisclosure(ctx, req); err != nil || decision.Decision != policy.Allow {
			return extloop.ExecutionModelGrant{}, policy.ErrDenied
		}
	}
	return extloop.ExecutionModelGrant{SessionID: binding.SessionID, ExecID: binding.ExecID, ExecEpoch: binding.ExecEpoch,
		RunID:        st.Executions[binding.ExecID].SourceRunID,
		BusinessLine: binding.BusinessLine, EndUser: binding.EndUser, Agent: st.Agent, ExpiresAt: lifetime.ExpiresAt,
		AllowedModels: ExecutionModels(def), AllowedSpeech: []string{c.ModelGateway.ASRModel, c.ModelGateway.TTSModel}}, nil
}

type executionServiceAdapter struct {
	core *Core
}

// ExecutionRoot 只读平台创建的父引用和父分片权威投影。读取失败时禁止给子任务另发额度。
func (a executionServiceAdapter) ExecutionRoot(ctx context.Context, st *session.State, id string) (string, *v1.ExecutionCallBudget, error) {
	budget := &v1.ExecutionCallBudget{Version: 1}
	if n, ok := a.core.opts.ManagedCallLimits[st.Created.BusinessLine]; ok {
		budget.Limit = &n
	}
	parent := st.Created.GetParent()
	if parent == nil {
		return id, budget, nil
	}
	p, err := a.core.Service.Load(ctx, parent.SessionId)
	if err != nil {
		return "", nil, err
	}
	expected, err := delegation.ChildSessionID(p.SessionID, parent.CallId, p.Created.EndUser)
	if err != nil || expected != st.SessionID || p.Created.EndUser != st.Created.EndUser || p.Created.BusinessLine != st.Created.BusinessLine || p.Closed != nil {
		return "", nil, service.ErrConflict
	}
	if ex := p.Executions[parent.RunId]; ex != nil {
		if !p.DispatchedEffects[parent.CallId] || !slices.Contains(ex.EffectIDs, parent.CallId) {
			return "", nil, service.ErrConflict
		}
		return ex.RootExecID, proto.CloneOf(ex.CallBudget), nil
	}
	if budget.Limit != nil {
		return "", nil, service.ErrExecutionConfiguration
	}
	return id, budget, nil
}

func (a executionServiceAdapter) BuildDecideRequest(ctx context.Context, st *session.State, execID string) (*v1.DecideRequest, error) {
	opts, err := a.core.ExecutionOptions(ctx, st)
	if err != nil {
		return nil, err
	}
	if st.CreatedEnvelope.GetBizVersion() == runtime.EntryAUnifiedRead && opts.OptionalMeta["entry"] != "bridge" {
		for _, cap := range opts.Capabilities {
			id := cap.GetCapabilityId()
			// 本机目录有独立的受信目标，不能从模型参数或远端适配器登记推导。
			if _, reserved := a.core.opts.EffectAdapters[effect.CapabilityAdapterID]; reserved {
				return nil, service.ErrExecutionConfiguration
			}
			opts.OptionalMeta["recipient."+id] = effect.CapabilityAdapterID
			opts.OptionalMeta["resource."+id] = id
		}
	}
	return a.core.Service.BuildDecideRequest(ctx, st, execID, opts)
}

func (a executionServiceAdapter) SubmitProposal(ctx context.Context, sid string, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
	return a.core.Service.SubmitProposal(ctx, sid, p, nil)
}

func (a executionServiceAdapter) DispatchPendingEffect(ctx context.Context, st *session.State, execID, runID string, attempt uint32) (bool, error) {
	return a.core.DispatchPendingEffect(ctx, st, execID, runID, attempt)
}

type v2LoopKey struct {
	businessLine, name string
}

type v2LoopRegistry struct {
	clients map[v2LoopKey]*v2LoopClient
}

type v2LoopClient struct {
	server extloop.Server
	bridge bridge.Client
}

func newV2LoopRegistry(reg *extloop.Registry, logger *slog.Logger) *v2LoopRegistry {
	out := &v2LoopRegistry{clients: map[v2LoopKey]*v2LoopClient{}}
	for _, s := range reg.Servers() {
		if !s.IsV2() {
			continue
		}
		srv := s
		out.clients[v2LoopKey{srv.BusinessLine, srv.Name}] = &v2LoopClient{
			server: srv,
			bridge: bridge.Client{
				URL:     srv.URL,
				Headers: maps.Clone(srv.Headers),
				HTTP:    reg.HTTPClient(),
				Profile: bridge.StandardProfile(bridge.TierL0Mediated),
				Audit: func(ctx context.Context, a bridge.Audit) {
					if logger != nil {
						logger.InfoContext(ctx, "external execution decision",
							"business_line", srv.BusinessLine, "loop", srv.Name,
							"session", a.SessionID, "execution", a.ExecID,
							"guarantee_tier", a.GuaranteeTier, bridge.UnmanagedEffects, a.UnmanagedSideEffectsPossible)
					}
				},
			},
		}
	}
	return out
}

func (r *v2LoopRegistry) ExecutionLoop(businessLine, name string) (runtime.ExecutionLoop, bool, error) {
	if r == nil {
		return nil, false, nil
	}
	c, ok := r.clients[v2LoopKey{businessLine, name}]
	if !ok {
		return nil, false, nil
	}
	return c, true, nil
}

func (c *v2LoopClient) Decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	return c.bridge.HandleDecide(ctx, req)
}

func (c *v2LoopClient) Timeout() time.Duration {
	if c.server.Timeout <= 0 {
		return extloop.DefaultTimeout
	}
	return c.server.Timeout
}

func (c *v2LoopClient) MaxBarrierRetries() int {
	if c.server.MaxBarrierRetries <= 0 {
		return extloop.DefaultMaxBarrierRetries
	}
	return c.server.MaxBarrierRetries
}

func (c *v2LoopClient) Debounce() time.Duration {
	return c.server.Debounce
}
