package wiring

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/faults"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/janitor"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// SecurityOptions 汇集身份校验、密钥、披露策略、同意与审核配置。
type SecurityOptions struct {
	Auth             auth.Verifier
	ClientAccess     *auth.ClientAccess
	SessionKeySecret []byte
	KernelKeys       *auth.KernelKeyring
	OutboxTokens     *outbox.TokenCodec
	NodeAuth         node.Authenticator
	EffectApproval   effect.Approval
	AcceptRelay      func(businessLine, destination string) bool
	DisclosureHooks  []policy.RiskHook
	Revocations      summary.RevocationChecker
	ConsentEnabled   func(businessLine string, kind consent.Kind) bool
	IdentityDomain   func(businessLine string) (domain string, known bool)
	Moderator        moderation.Moderator
}

// ModelOptions 汇集语言、语音与实时模型网关配置。
type ModelOptions struct {
	Model        model.Provider
	Speech       modelgw.SpeechProvider
	ASRModel     string
	TTSModel     string
	Realtime     *realtime.Gateway
	LoopModelMax int
}

// LimitOptions 汇集配额、并发、超时与生命周期边界配置。
type LimitOptions struct {
	ManagedCallLimits map[string]int64
	DefaultTimeout    time.Duration
	NodeCacheTTL      time.Duration
	EndUserGrace      time.Duration
	LeaseTTL          time.Duration
	DrainTimeout      time.Duration
	Meter             *usage.Meter
	Quotas            *usage.Quotas
	SandboxTools      bool
}

// ObservabilityOptions 汇集日志、追踪、实时总线、推送与调试注错配置。
type ObservabilityOptions struct {
	Logger       *slog.Logger
	Tracer       *tracing.Tracer
	Live         live.Bus
	LiveEndpoint string
	Pusher       notify.Pusher
	Injector     *faults.Injector
}

// Options 是装配纯 L0 内核对象图的配置输入（零业务/L1/Gateway 依赖）。
type Options struct {
	Clock           clock.Clock
	IDs             func(prefix string) ids.Generator
	Targets         target.Registry
	HTTPClient      *http.Client
	Blobs           artifact.BlobStore
	MCP             capability.MCPSource
	Local           []capability.Capability
	EffectAdapters  map[string]effect.AdapterClient
	ApprovalFields  map[string]func(*v2.EffectIntent) ([]string, error)
	ResolveEffect   service.EffectPolicyResolver
	ExecutionTarget func(ctx context.Context, st *session.State, capabilityID string) (recipient, resource string, err error)

	// ExecutionMandatory 在远端决策和提案提交时校验强制约束。声明强制约束的目标必须配置。
	ExecutionMandatory v2.MandatoryValidator

	// RecoverCallTools 仅供自定义通话编排器或测试替身覆盖，各角色须使用相同的恢复语义。
	RecoverCallTools func(context.Context, *session.State, string) (bool, error)

	Security      SecurityOptions
	Models        ModelOptions
	Limits        LimitOptions
	Observability ObservabilityOptions
}

// Kernel 是纯 L0 内核对象图（ADR-0073、ADR-0079、ADR-0080），零 L2/L3 依赖。
type Kernel struct {
	Stores       Stores
	Store        *session.Store
	Artifacts    *artifact.Service
	Hub          *node.Hub
	Grants       *grant.Authority
	Catalog      *capability.Catalog
	Delegator    *delegation.Delegator
	Dispatch     *delegation.Router
	Service      *service.Service
	ModelGateway *modelgw.Gateway
	Notifier     *notify.Notifier
	EndUserData  []lifecycle.EndUserHolder

	targets targetDirectory
	opts    Options
}

// New 装配纯 L0 内核对象图。
func New(stores Stores, opts Options) *Kernel {
	opts.Limits.ManagedCallLimits = maps.Clone(opts.Limits.ManagedCallLimits)
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	if opts.Limits.EndUserGrace <= 0 {
		opts.Limits.EndUserGrace = lifecycle.DefaultEndUserGrace
	}
	if opts.Limits.Meter != nil {
		opts.Limits.Meter.Deletions = stores.Deletions
	}
	if opts.IDs == nil {
		opts.IDs = func(string) ids.Generator { return ids.Random() }
	}
	k := &Kernel{
		Stores: stores,
		opts:   opts,
		targets: targetDirectory{
			reg: opts.Targets, http: opts.HTTPClient, logger: opts.Observability.Logger,
			mandatory: opts.ExecutionMandatory,
		},
	}
	k.initPlatform()
	k.initService()
	k.initDisclosure()
	k.initEffects()
	k.registerEndUserData()
	k.initModelGateway()
	k.connectCapabilities()
	return k
}

// Options 返回内核当前装配选项的只读副本（供 L2 gateway 装配使用）。
func (k *Kernel) Options() Options { return k.opts }

// AllowedRealtimeModels 返回指定执行目标允许的实时语音模型清单。
func (k *Kernel) AllowedRealtimeModels(businessLine string, ref *v2.TargetRef) []string {
	return k.targets.AllowedRealtimeModels(businessLine, ref)
}

func (k *Kernel) now() time.Time { return k.opts.Clock.Now() }

func (k *Kernel) initPlatform() {
	stores, opts := &k.Stores, &k.opts
	k.Store = &session.Store{
		Log: stores.Log, Waking: stores.Waking, IDs: opts.IDs("id"), Clock: opts.Clock,
		Snapshots: stores.Snapshots, Deletions: stores.Deletions, Outbox: stores.Outbox, Interactions: stores.Interactions,
	}
	k.Artifacts = &artifact.Service{
		Meta: stores.ArtifactMeta, Blobs: opts.Blobs, IDs: opts.IDs("art"), Clock: opts.Clock,
		Deletions: stores.Deletions,
	}
	k.Hub = &node.Hub{
		Dir: stores.Dir, Inbox: stores.Inbox, Store: k.Store, Auth: opts.Security.NodeAuth, Push: stores.Push,
		Deletions: stores.Deletions, Clock: opts.Clock, Logger: opts.Observability.Logger, Tracer: opts.Observability.Tracer,
	}
	if opts.Observability.Logger != nil {
		k.Hub.Waker = node.LogWaker{Logger: opts.Observability.Logger}
	}
	if opts.Observability.Pusher != nil {
		k.Notifier = &notify.Notifier{
			Registry: stores.Push, Presence: stores.Presence, Pusher: opts.Observability.Pusher,
			Clock: opts.Clock, Logger: opts.Observability.Logger,
		}
	}
	if stores.Grants != nil {
		k.Grants = &grant.Authority{
			Store:          stores.Grants,
			Deletions:      stores.Deletions,
			Clock:          opts.Clock,
			IDs:            opts.IDs("grt"),
			IdentityDomain: opts.Security.IdentityDomain,
		}
	}
	var dir node.Directory = stores.Dir
	if opts.Observability.Injector != nil {
		dir = faults.Directory{Directory: dir, Injector: opts.Observability.Injector}
	}
	k.Catalog = &capability.Catalog{
		Nodes:          dir,
		MCP:            opts.MCP,
		Agents:         k.targets,
		DefaultTimeout: opts.Limits.DefaultTimeout,
		NodeCacheTTL:   opts.Limits.NodeCacheTTL,
		Clock:          opts.Clock,
	}
	if opts.Limits.SandboxTools {
		k.Catalog.Sandbox = &capability.SandboxTools{Specs: sandbox.Specs(), NodeID: sandbox.NodeID}
	}
	k.Delegator = &delegation.Delegator{Artifacts: k.Artifacts, Logger: opts.Observability.Logger, Tracer: opts.Observability.Tracer}
	k.Dispatch = &delegation.Router{Next: &sandbox.Router{Hub: k.Hub, Queue: stores.SandboxQueue}, Delegator: k.Delegator}
}

func (k *Kernel) initService() {
	stores, opts := &k.Stores, &k.opts
	var tiers usage.TierStore
	if stores.Tiers != nil {
		tiers = usage.NewTierCache(stores.Tiers, opts.Clock)
	}
	if opts.Limits.Quotas != nil {
		opts.Limits.Quotas.Tiers = tiers
	}
	var consents consent.Store
	if stores.Consents != nil {
		consents = consent.NewCache(stores.Consents, opts.Clock)
	}
	approval := opts.Security.EffectApproval
	if approval.Clock == nil {
		approval.Clock = k.Store.Clock
	}
	if approval.IDs == nil {
		approval.IDs = k.Store.IDs
	}
	if approval.Artifacts == nil {
		approval.Artifacts = stores.ArtifactMeta
	}
	moderator := opts.Security.Moderator
	if opts.Observability.Injector != nil {
		moderator = faults.Moderator{Next: moderator, Injector: opts.Observability.Injector}
	}
	k.Service = &service.Service{
		Store: k.Store, Index: stores.Index, Deletions: stores.Deletions, Janitor: stores.JanitorQueue,
		SessionKeySecret: opts.Security.SessionKeySecret,
		Targets:          k.targets,
		Nodes:            k.Dispatch, CallPresence: stores.Presence,
		InputAcceptances: stores.InputAcceptances, Interactions: stores.Interactions,
		ExecutionTransaction: stores.executionTx(k.Store), KernelKeys: opts.Security.KernelKeys,
		ProposalReceipts: stores.ProposalReceipts, Effects: stores.Effects,
		EffectApproval: approval, ResolveEffect: opts.ResolveEffect,
		Summaries: stores.Summaries, Revocations: stores.Revocations, RevocationChecker: opts.Security.Revocations,
		Budgets: stores.Budgets, Quotas: opts.Limits.Quotas, Tiers: tiers,
		Consents: consents, ConsentEnabled: opts.Security.ConsentEnabled,
		Moderator: moderator, Artifacts: k.Artifacts, Tracer: opts.Observability.Tracer,
	}
	k.Service.RecoverCallTools = opts.RecoverCallTools
	if k.Service.RecoverCallTools == nil {
		k.Service.RecoverCallTools = k.Service.DefaultRecoverCallTools
	}
	if opts.Targets != nil {
		k.Service.CapabilityScope = func(ctx context.Context, st *session.State) ([]*v2.CapabilityVersion, error) {
			return runtime.AvailableCapabilityScope(ctx, k.Catalog, opts.Targets, st)
		}
	}
}

func (k *Kernel) initDisclosure() {
	stores, opts := &k.Stores, &k.opts
	enabled := opts.Security.ConsentEnabled
	if enabled == nil {
		enabled = func(string, consent.Kind) bool { return true }
	}
	k.Service.ConsentEnabled = enabled
	evaluator := &policy.Evaluator{
		Consents: kernelConsents{Store: stores.Consents, enabled: enabled},
		Clock:    opts.Clock,
		Hooks:    opts.Security.DisclosureHooks,
		CheckContext: func(ctx context.Context) error {
			return pg.CheckPool(ctx, nil)
		},
	}
	if stores.ArtifactMeta != nil {
		evaluator.ArtifactBlocked = k.Artifacts.Stat
		evaluator.CheckSnapshotSource = k.Service.CheckSnapshotSource
	}
	k.Service.Policy = evaluator
	k.Delegator.Policy = evaluator
	if stores.Revocations != nil {
		summaryCheck := revocation.Checker{
			Store: stores.Revocations, Deletions: stores.Deletions,
			Additional: opts.Security.Revocations, CheckSource: k.checkSummarySource,
		}
		disclosureCheck := summaryCheck
		disclosureCheck.CheckSource = k.checkArtifactDisclosureSource
		k.Service.RevocationChecker = summaryCheck
		evaluator.Revocations = disclosureCheck
	}
}

func (k *Kernel) checkSummarySource(ctx context.Context, bl, eu string, src summary.SourceVersion) (bool, string, error) {
	if src.Kind == "consent" {
		at, err := k.Service.GetAuthoritativeConsent(ctx, bl, eu, consent.Kind(src.ID))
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
	err := k.Artifacts.CheckSource(ctx, id)
	if errors.Is(err, artifact.ErrNotFound) {
		return true, "source_erased", nil
	}
	return false, "", err
}

func (k *Kernel) checkArtifactDisclosureSource(ctx context.Context, _, _ string, src summary.SourceVersion) (bool, string, error) {
	if src.Kind != "artifact" {
		return false, "", nil
	}
	if k.Artifacts.Meta == nil {
		return true, "source_erased", nil
	}
	id, ok := artifact.ParseURI(src.VersionRef)
	if !ok {
		id = src.ID
	}
	_, err := k.Artifacts.Lookup(ctx, id)
	if errors.Is(err, artifact.ErrNotFound) {
		return true, "source_erased", nil
	}
	return false, "", err
}

type kernelConsents struct {
	consent.Store
	enabled func(string, consent.Kind) bool
}

func (s kernelConsents) Get(ctx context.Context, bl, eu string, kind consent.Kind) (time.Time, error) {
	return s.GetAuthoritative(ctx, bl, eu, kind)
}

func (s kernelConsents) GetAuthoritative(ctx context.Context, bl, eu string, kind consent.Kind) (time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	if !s.enabled(bl, kind) || s.Store == nil {
		return time.Time{}, nil
	}
	return consent.GetAuthoritative(ctx, s.Store, bl, eu, kind)
}

func (k *Kernel) initEffects() {
	stores, opts := &k.Stores, &k.opts
	if len(opts.ApprovalFields) > 0 {
		k.Service.ApprovalFields = maps.Clone(opts.ApprovalFields)
	}
	if k.Service.ResolveEffect == nil {
		k.Service.ResolveEffect = k.ResolveEffect
	}
	if opts.Security.AcceptRelay != nil {
		resolve := k.Service.ResolveEffect
		k.Service.ResolveEffect = func(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
			rules, err := resolve(ctx, st, intent)
			if err != nil {
				return rules, err
			}
			if rules.AllowUntrusted && opts.Security.AcceptRelay(st.Created.BusinessLine, intent.Recipient) && rules.Capability != nil &&
				!slices.Contains(rules.Capability.AllowedDataLabels, policy.UntrustedExternal) {
				rules.Capability = proto.CloneOf(rules.Capability)
				rules.Capability.AllowedDataLabels = append(rules.Capability.AllowedDataLabels, policy.UntrustedExternal)
			}
			return rules, nil
		}
	}
	if stores.Effects == nil {
		return
	}
	if stores.Budgets != nil {
		stores.Effects = budgetReconcileEffects{Effects: stores.Effects, holdUnknown: k.Service.HoldUnknownEffectBudget}
	}
	stores.Effects = disclosureEffects{Effects: stores.Effects, checkRetry: k.Service.AuthorizeEffectRetry}
	k.Service.Effects = stores.Effects
}

func (k *Kernel) registerEndUserData() {
	if k.Service.Tiers != nil {
		k.EndUserData = append(k.EndUserData, lifecycle.EndUserHolder{Name: "tiers", Delete: func(ctx context.Context, bl, eu string) error {
			return k.Service.Tiers.Delete(ctx, bl, eu)
		}, Invalidate: func(bl, eu string) {
			if cache, ok := k.Service.Tiers.(interface{ Invalidate(string, string) }); ok {
				cache.Invalidate(bl, eu)
			}
		}})
	}
	if k.Service.Consents != nil {
		k.EndUserData = append(k.EndUserData, lifecycle.EndUserHolder{Name: "consents", Delete: func(ctx context.Context, bl, eu string) error {
			return k.Service.Consents.DeleteEndUser(ctx, bl, eu)
		}, Invalidate: func(bl, eu string) {
			if cache, ok := k.Service.Consents.(interface{ Invalidate(string, string) }); ok {
				cache.Invalidate(bl, eu)
			}
		}})
	}
	if k.Grants != nil {
		k.EndUserData = append(k.EndUserData, lifecycle.EndUserHolder{Name: "grants", Delete: k.Grants.DeleteEndUser})
	}
	if k.Stores.Revocations != nil {
		k.EndUserData = append(k.EndUserData, lifecycle.EndUserHolder{Name: "revocations", Delete: func(ctx context.Context, bl, eu string) error {
			return k.Service.Revocations.DeleteEndUser(ctx, bl, eu)
		}})
	}
	if k.Stores.Budgets != nil {
		k.EndUserData = append(k.EndUserData, lifecycle.EndUserHolder{Name: "budgets", Delete: func(ctx context.Context, bl, eu string) error {
			return k.Service.Budgets.DeleteEndUser(ctx, bl, eu)
		}})
	}
	k.EndUserData = append(k.EndUserData,
		lifecycle.EndUserHolder{Name: "nodes", Delete: func(ctx context.Context, bl, eu string) error {
			if k.Hub.Dir == nil {
				return nil
			}
			return k.Hub.DeleteEndUser(ctx, bl, eu)
		}},
		lifecycle.EndUserHolder{Name: "usage", Delete: func(ctx context.Context, bl, eu string) error {
			if k.Stores.Usage == nil {
				return nil
			}
			return k.Stores.Usage.DeleteEndUser(ctx, bl, eu)
		}},
		lifecycle.EndUserHolder{Name: "push", Delete: func(ctx context.Context, bl, eu string) error {
			if k.Stores.Push == nil {
				return nil
			}
			return k.Stores.Push.DeleteEndUser(ctx, bl, eu)
		}},
	)
	k.Service.EndUserData = func() []lifecycle.EndUserHolder { return k.EndUserData }
}

func (k *Kernel) initModelGateway() {
	stores, opts := &k.Stores, &k.opts
	k.ModelGateway = &modelgw.Gateway{
		Model: opts.Models.Model, Speech: opts.Models.Speech,
		ASRModel: opts.Models.ASRModel, TTSModel: opts.Models.TTSModel, Realtime: opts.Models.Realtime,
		Clock: opts.Clock, IDs: opts.IDs("use"), Meter: opts.Limits.Meter, Quotas: opts.Limits.Quotas,
		Deletions: stores.Deletions, RemoteMax: opts.Models.LoopModelMax, Streams: stores.ModelStreams,
	}
	if opts.Security.Moderator != nil {
		k.ModelGateway.Moderator = k.Service.Moderator
	}
}

func (k *Kernel) connectCapabilities() {
	stores, opts := &k.Stores, &k.opts
	local := slices.Clone(opts.Local)
	if len(local) == 0 {
		local = []capability.Capability{capability.ClockNow(opts.Clock)}
	}
	k.Catalog.Local = capability.NewRegistry(append(local, k.Service.ScheduleCapability())...)
	k.Delegator.Service = k.Service
	k.Service.CancelChild = func(ctx context.Context, parentSession, effectID, endUser string) error {
		if k.Delegator == nil || k.Delegator.Service == nil {
			return nil
		}
		childID, err := delegation.ChildSessionID(parentSession, effectID, endUser)
		if err != nil {
			return err
		}
		err = k.Delegator.Cancel(ctx, delegation.NodeID(childID), effectID)
		if errors.Is(err, session.ErrGone) || errors.Is(err, service.ErrNotFound) {
			return nil
		}
		return err
	}
	k.Hub.Results = k.Service
	k.Hub.LateResults = k.Service
	k.Hub.Queue = stores.Queue
}

// WorkerConfig 返回纯 L0 v2 Execution Worker 配置。
func (k *Kernel) WorkerConfig(id string, pool workqueue.Pool, idle *workqueue.IdleGate) runtime.Config {
	cfg := runtime.Config{
		ID: id, Store: k.Store, Queue: k.Stores.Queue, Targets: k.opts.Targets,
		ModelGateway: k.ModelGateway, ExecutionLoops: k.targets, AcceptRelay: k.opts.Security.AcceptRelay,
		ExecutionService: kernelExecutionAdapter{kernel: k},
		RecoverCallTools: func(ctx context.Context, st *session.State) (bool, error) {
			if !st.HasCallToolRequests() {
				return false, nil
			}
			if k.Service.RecoverCallTools == nil {
				return false, service.ErrExecutionConfiguration
			}
			return k.Service.RecoverCallTools(ctx, st, "")
		},
		Policy: k.Service.Policy, CurrentCapabilityScope: k.Service.CurrentCapabilityScope,
		Catalog: k.Catalog, Delegation: k.Delegator,
		Live: k.opts.Observability.Live, LiveEndpoint: k.opts.Observability.LiveEndpoint,
		Logger: k.opts.Observability.Logger, Tracer: k.opts.Observability.Tracer,
		LeaseTTL: k.opts.Limits.LeaseTTL, Heartbeat: k.opts.Limits.LeaseTTL / 3, Idle: idle, Pool: pool,
		Meter: k.opts.Limits.Meter, Quotas: k.opts.Limits.Quotas,
		DrainTimeout: k.opts.Limits.DrainTimeout, Faults: k.opts.Observability.Injector,
		Schedules: k.Service,
	}
	if k.Notifier != nil {
		cfg.Notify = k.Notifier
	}
	return cfg
}

// ControllerConfig 返回沙箱控制器配置。
func (k *Kernel) ControllerConfig(id string, provider sandbox.Provider, idle *workqueue.IdleGate) *sandbox.Controller {
	c := &sandbox.Controller{
		ID: id, Queue: k.Stores.SandboxQueue, Hub: k.Hub, Provider: provider,
		Activity: k.Stores.Activity, Ledger: k.Stores.Ledger, Artifacts: k.Artifacts, Clock: k.opts.Clock, Logger: k.opts.Observability.Logger,
		Lifecycle: &lifecycle.Guard{Index: k.Stores.Index, Deletions: k.Stores.Deletions}, Idle: idle, Meter: k.opts.Limits.Meter,
		LeaseTTL: k.opts.Limits.LeaseTTL, Heartbeat: k.opts.Limits.LeaseTTL / 3, Tracer: k.opts.Observability.Tracer,
	}
	if keys := k.opts.Security.KernelKeys; keys != nil && keys.HasExecutionKeys() {
		k.configureControlledSandbox(c)
	}
	return c
}

// Janitor 返回纯 L0 垃圾回收与生命周期清理器。
func (k *Kernel) Janitor(id string, provider sandbox.Provider, retention map[string]lifecycle.Retention, usageRetention time.Duration) *janitor.Janitor {
	workspaces := sandbox.Workspaces{Queue: k.Stores.SandboxQueue, Provider: provider, Activity: k.Stores.Activity}
	return &janitor.Janitor{
		ID: id, Queue: k.Stores.JanitorQueue, Outbox: k.Stores.Outbox, Service: k.Service, Store: k.Store,
		Data: SessionData(k.Stores, workspaces, k.Artifacts), Artifacts: k.Artifacts,
		Workspaces: workspaces, Inbox: k.Stores.Inbox, Nodes: k.Stores.Dir, Ledger: k.Stores.Ledger,
		Queues: map[string]workqueue.Queue{"sessions": k.Stores.Queue, "sandboxes": k.Stores.SandboxQueue, "janitor": k.Stores.JanitorQueue},
		Index:  k.Stores.Index, Deletions: k.Stores.Deletions, Retention: retention, Clock: k.opts.Clock, Logger: k.opts.Observability.Logger,
		LeaseTTL: k.opts.Limits.LeaseTTL, Usage: k.Stores.Usage, UsageRetention: usageRetention, Presence: k.Stores.Presence,
		EndUserGrace: k.opts.Limits.EndUserGrace, EndUserData: k.EndUserData, ReapModelStreams: k.ModelGateway.ReapStreams,
		ContinueIndependent: k.Stores.shards != nil && !k.Stores.shards.deterministic,
	}
}

// FeedSource 返回网关共享事件流读者配置。
func (k *Kernel) FeedSource() feed.Source {
	return feed.Source{
		Log: k.Stores.Log, Live: k.opts.Observability.Live, Deletions: k.Stores.Deletions,
		Hub: &feed.Hub{Log: k.Stores.Log, Tracer: k.opts.Observability.Tracer}, Tracer: k.opts.Observability.Tracer,
	}
}
