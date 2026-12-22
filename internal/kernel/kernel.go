package kernel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/call"
	"yanshi/internal/call/calltask"
	"yanshi/internal/capability"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/decider"
	"yanshi/internal/decision"
	"yanshi/internal/delegation"
	"yanshi/internal/effect"
	"yanshi/internal/extloop"
	"yanshi/internal/faults"
	"yanshi/internal/feed"
	"yanshi/internal/grant"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/janitor"
	"yanshi/internal/lifecycle"
	"yanshi/internal/live"
	"yanshi/internal/model"
	"yanshi/internal/modelgw"
	"yanshi/internal/moderation"
	"yanshi/internal/node"
	"yanshi/internal/notify"
	"yanshi/internal/outbox"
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
	"yanshi/internal/target"
	"yanshi/internal/tracing"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
)

// Options 是装配纯 L0 内核对象图的全部配置输入，零业务/L1 强依赖。
type Options struct {
	Clock             clock.Clock
	IDs               func(prefix string) ids.Generator
	Targets           target.Registry
	HTTPClient        *http.Client
	Auth              auth.Verifier
	ClientAccess      *auth.ClientAccess
	SessionKeySecret  []byte
	KernelKeys        *auth.KernelKeyring
	OutboxTokens      *outbox.TokenCodec
	Blobs             artifact.BlobStore
	NodeAuth          node.Authenticator
	Model             model.Provider
	Speech            modelgw.SpeechProvider
	ASRModel          string
	TTSModel          string
	Realtime          *realtime.Gateway
	SandboxTools      bool
	MCP               capability.MCPSource
	Local             []capability.Capability
	EffectAdapters    map[string]effect.AdapterClient
	ApprovalFields    map[string]func(*v1.EffectIntent) ([]string, error)
	EffectApproval    effect.Approval
	ResolveEffect     service.EffectPolicyResolver
	ExecutionTarget   func(ctx context.Context, st *session.State, capabilityID string) (recipient, resource string, err error)
	AcceptRelay       func(businessLine, destination string) bool
	ManagedCallLimits map[string]int64
	DisclosureHooks   []policy.RiskHook
	Revocations       summary.RevocationChecker
	// ConsentEnabled 声明业务线启用的同意类型（例如由 auth.BusinessLine.Consents 驱动），不硬编码业务领域常量。
	ConsentEnabled    func(businessLine string, kind consent.Kind) bool
	IdentityDomain    func(businessLine string) (domain string, known bool)
	LoopModelMax      int
	DefaultTimeout    time.Duration
	NodeCacheTTL      time.Duration
	BackgroundGrace   time.Duration
	BackgroundTimeout time.Duration
	EndUserGrace      time.Duration
	Moderator         moderation.Moderator
	Injector          *faults.Injector
	InjectionCheck    decision.Decider
	Meter             *usage.Meter
	Quotas            *usage.Quotas
	Pusher            notify.Pusher
	Live              live.Bus
	LiveEndpoint      string
	LeaseTTL          time.Duration
	DrainTimeout      time.Duration
	Logger            *slog.Logger
	Tracer            *tracing.Tracer
}

// Kernel 是纯 L0 内核对象图（ADR-0073、ADR-0079）。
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
	LoopModels   *extloop.Endpoint
	Calls        *call.Manager
	Speech       *speech.Service
	Notifier     *notify.Notifier
	EndUserData  []lifecycle.EndUserHolder

	targets targetDirectory
	opts    Options
}

// New 装配纯 L0 内核对象图。
func New(stores Stores, opts Options) *Kernel {
	opts.ManagedCallLimits = maps.Clone(opts.ManagedCallLimits)
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	if opts.EndUserGrace <= 0 {
		opts.EndUserGrace = lifecycle.DefaultEndUserGrace
	}
	if opts.Meter != nil {
		opts.Meter.Deletions = stores.Deletions
	}
	if opts.IDs == nil {
		opts.IDs = func(string) ids.Generator { return ids.Random() }
	}
	k := &Kernel{
		Stores:  stores,
		opts:    opts,
		targets: targetDirectory{reg: opts.Targets, http: opts.HTTPClient, logger: opts.Logger},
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
		Dir: stores.Dir, Inbox: stores.Inbox, Store: k.Store, Auth: opts.NodeAuth, Push: stores.Push,
		Deletions: stores.Deletions, Clock: opts.Clock, Logger: opts.Logger, Tracer: opts.Tracer,
	}
	if opts.Logger != nil {
		k.Hub.Waker = node.LogWaker{Logger: opts.Logger}
	}
	if opts.Pusher != nil {
		k.Notifier = &notify.Notifier{
			Registry: stores.Push, Presence: stores.Presence, Pusher: opts.Pusher, Clock: opts.Clock, Logger: opts.Logger,
		}
	}
	if stores.Grants != nil {
		k.Grants = &grant.Authority{
			Store:          stores.Grants,
			Deletions:      stores.Deletions,
			Clock:          opts.Clock,
			IDs:            opts.IDs("grt"),
			IdentityDomain: opts.IdentityDomain,
		}
	}
	var dir node.Directory = stores.Dir
	if opts.Injector != nil {
		dir = faults.Directory{Directory: dir, Injector: opts.Injector}
	}
	k.Catalog = &capability.Catalog{
		Nodes:          dir,
		MCP:            opts.MCP,
		Agents:         k.targets,
		DefaultTimeout: opts.DefaultTimeout,
		NodeCacheTTL:   opts.NodeCacheTTL,
		Clock:          opts.Clock,
	}
	if opts.SandboxTools {
		k.Catalog.Sandbox = &capability.SandboxTools{Specs: sandbox.Specs(), NodeID: sandbox.NodeID}
	}
	k.Delegator = &delegation.Delegator{Artifacts: k.Artifacts, Logger: opts.Logger, Tracer: opts.Tracer}
	k.Dispatch = &delegation.Router{Next: &sandbox.Router{Hub: k.Hub, Queue: stores.SandboxQueue}, Delegator: k.Delegator}
}

func (k *Kernel) initService() {
	stores, opts := &k.Stores, &k.opts
	var tiers usage.TierStore
	if stores.Tiers != nil {
		tiers = usage.NewTierCache(stores.Tiers, opts.Clock)
	}
	if opts.Quotas != nil {
		opts.Quotas.Tiers = tiers
	}
	var consents consent.Store
	if stores.Consents != nil {
		consents = consent.NewCache(stores.Consents, opts.Clock)
	}
	approval := opts.EffectApproval
	if approval.Clock == nil {
		approval.Clock = k.Store.Clock
	}
	if approval.IDs == nil {
		approval.IDs = k.Store.IDs
	}
	if approval.Artifacts == nil {
		approval.Artifacts = stores.ArtifactMeta
	}
	moderator := opts.Moderator
	if opts.Injector != nil {
		moderator = faults.Moderator{Next: moderator, Injector: opts.Injector}
	}
	k.Service = &service.Service{
		Store: k.Store, Index: stores.Index, Deletions: stores.Deletions, Janitor: stores.JanitorQueue,
		SessionKeySecret: opts.SessionKeySecret,
		Agents:           k.targets, AgentAccess: k.targets,
		Nodes: k.Dispatch, CallPresence: stores.Presence,
		InputAcceptances: stores.InputAcceptances, Interactions: stores.Interactions,
		ExecutionTransaction: stores.executionTx(k.Store), KernelKeys: opts.KernelKeys,
		ProposalReceipts: stores.ProposalReceipts, Effects: stores.Effects,
		EffectApproval: approval, ResolveEffect: opts.ResolveEffect,
		Summaries: stores.Summaries, Revocations: stores.Revocations, RevocationChecker: opts.Revocations,
		Budgets: stores.Budgets, Quotas: opts.Quotas, Tiers: tiers,
		Consents: consents, ConsentEnabled: opts.ConsentEnabled,
		Moderator: moderator, Artifacts: k.Artifacts, Tracer: opts.Tracer,
	}
	if opts.Targets != nil {
		k.Service.CapabilityScope = func(ctx context.Context, st *session.State) ([]*v1.CapabilityVersion, error) {
			return runtime.AvailableCapabilityScope(ctx, k.Catalog, k.targets, st)
		}
	}
}

func (k *Kernel) initDisclosure() {
	stores, opts := &k.Stores, &k.opts
	enabled := opts.ConsentEnabled
	if enabled == nil {
		enabled = func(string, consent.Kind) bool { return true }
	}
	k.Service.ConsentEnabled = enabled
	evaluator := &policy.Evaluator{
		Consents: kernelConsents{Store: stores.Consents, enabled: enabled},
		Clock:    opts.Clock,
		Hooks:    opts.DisclosureHooks,
		CheckContext: func(ctx context.Context) error {
			return pg.CheckPool(ctx, nil)
		},
	}
	if stores.ArtifactMeta != nil {
		evaluator.ArtifactBlocked = k.Artifacts.Stat
	}
	k.Service.Policy = evaluator
	k.Delegator.Policy = evaluator
	if stores.Revocations != nil {
		summaryCheck := revocation.Checker{
			Store: stores.Revocations, Deletions: stores.Deletions,
			Additional: opts.Revocations, CheckSource: k.checkSummarySource,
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
	if opts.AcceptRelay != nil {
		resolve := k.Service.ResolveEffect
		k.Service.ResolveEffect = func(ctx context.Context, st *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
			rules, err := resolve(ctx, st, intent)
			if err != nil {
				return rules, err
			}
			if st.Created.GetParent() != nil && rules.AllowUntrusted && opts.AcceptRelay(st.Created.BusinessLine, intent.Recipient) && rules.Capability != nil {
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
		Model: opts.Model, Speech: opts.Speech, ASRModel: opts.ASRModel, TTSModel: opts.TTSModel, Realtime: opts.Realtime,
		Clock: opts.Clock, IDs: opts.IDs("use"), Meter: opts.Meter, Quotas: opts.Quotas,
		Deletions: stores.Deletions, RemoteMax: opts.LoopModelMax, Streams: stores.ModelStreams,
	}
	if opts.Moderator != nil {
		k.ModelGateway.Moderator = k.Service.Moderator
	}
	if opts.KernelKeys != nil {
		k.LoopModels = &extloop.Endpoint{
			Gateway:            k.ModelGateway,
			IDs:                opts.IDs("use"),
			AuthorizeExecution: k.executionModelGrant,
			Access:             k.targets,
			Logger:             opts.Logger,
			Tracer:             opts.Tracer,
		}
	}
	remoteCall := call.RemoteOrchestrator{Targets: opts.Targets, HTTP: opts.HTTPClient}
	k.Service.RecoverCallTools = func(ctx context.Context, st *session.State, streamID string) (bool, error) {
		return calltask.Recover(ctx, k.Service, st, streamID, remoteCall)
	}
	// 纯 L0 语音与通话：不注入 stdloop/readaloud/callorch，完全依赖领域中性默认策略与跨进程 PrepareCall。
	k.Speech = &speech.Service{Gateway: k.ModelGateway, Logger: opts.Logger}
	k.Calls = &call.Manager{
		Service:               k.Service,
		Gateway:               k.ModelGateway,
		Orchestrator:          remoteCall,
		AllowedRealtimeModels: k.targets.allowedRealtimeModels,
		Feed:                  k.FeedSource(),
		Logger:                opts.Logger,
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
	k.Hub.Results = k.Service
	k.Hub.LateResults = k.Service
	k.Hub.Queue = stores.Queue
}

func (k *Kernel) executionModelGrant(ctx context.Context, token string) (extloop.ExecutionModelGrant, error) {
	st, binding, lifetime, err := k.Service.AuthorizeExecutionModel(ctx, token)
	if err != nil {
		return extloop.ExecutionModelGrant{}, err
	}
	t, err := k.targets.resolve(binding.BusinessLine, st.Agent)
	if err != nil {
		return extloop.ExecutionModelGrant{}, policy.ErrDenied
	}
	req := st.DisclosureRequest(policy.ExitExternalLoop, binding.BusinessLine+"/model-gateway")
	for _, fact := range st.History {
		req.ArtifactRefs = append(req.ArtifactRefs, session.EventArtifactRefs(fact)...)
	}
	if k.Service.Policy != nil {
		if d, err := k.Service.Policy.AuthorizeDisclosure(ctx, req); err != nil || d.Decision != policy.Allow {
			return extloop.ExecutionModelGrant{}, policy.ErrDenied
		}
	}
	return extloop.ExecutionModelGrant{
		SessionID: binding.SessionID, ExecID: binding.ExecID, ExecEpoch: binding.ExecEpoch,
		RunID:        st.Executions[binding.ExecID].SourceRunID,
		BusinessLine: binding.BusinessLine, EndUser: binding.EndUser, Agent: st.Agent, ExpiresAt: lifetime.ExpiresAt,
		AllowedModels: slices.Clone(t.AllowedModels),
		AllowedSpeech: []string{k.ModelGateway.ASRModel, k.ModelGateway.TTSModel},
	}, nil
}

// ExecutionOptions 根据 Target 注册表构造 v2 决策上下文选项（仅传递硬安全上界与目标元信息）。
func (k *Kernel) ExecutionOptions(ctx context.Context, st *session.State) (service.DecideOptions, error) {
	t, err := k.targets.resolve(st.Created.GetBusinessLine(), st.Agent)
	if err != nil {
		return service.DecideOptions{}, err
	}
	opts := service.DecideOptions{
		AllowedModels: slices.Clone(t.AllowedModels),
		OptionalMeta: map[string]string{
			"target_id":      t.ID,
			"target_version": t.Version,
			"end_user":       st.Created.GetEndUser(),
		},
	}
	opts.Capabilities, err = runtime.ExecutionCapabilities(ctx, k.Catalog, k.targets, st, targetToDefinition(t), k.Service.CurrentCapabilityScope)
	if err != nil {
		return service.DecideOptions{}, err
	}
	if targetFn := k.opts.ExecutionTarget; targetFn != nil {
		for _, capSpec := range opts.Capabilities {
			id := capSpec.GetCapabilityId()
			recipient, resource, err := targetFn(ctx, st, id)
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

// WorkerConfig 返回纯 L0 v2 Execution Worker 配置。
func (k *Kernel) WorkerConfig(id string, pool workqueue.Pool, idle *workqueue.IdleGate) runtime.Config {
	cfg := runtime.Config{
		ID: id, Store: k.Store, Queue: k.Stores.Queue, Agents: k.targets,
		ModelGateway: k.ModelGateway, ExecutionLoops: k.targets, AcceptRelay: k.opts.AcceptRelay,
		ExecutionService: kernelExecutionAdapter{kernel: k},
		RecoverCallTools: func(ctx context.Context, st *session.State) (bool, error) {
			return k.Service.RecoverCallTools(ctx, st, "")
		},
		Policy: k.Service.Policy, CurrentCapabilityScope: k.Service.CurrentCapabilityScope,
		Catalog: k.Catalog, Dispatch: k.Dispatch, Delegation: k.Delegator, InjectionCheck: k.opts.InjectionCheck,
		Artifacts: k.Artifacts, Live: k.opts.Live, LiveEndpoint: k.opts.LiveEndpoint, Logger: k.opts.Logger,
		Tracer: k.opts.Tracer, LeaseTTL: k.opts.LeaseTTL, Heartbeat: k.opts.LeaseTTL / 3, Idle: idle, Pool: pool,
		Meter: k.opts.Meter, Quotas: k.opts.Quotas, Moderator: k.Service.Moderator,
		DrainTimeout: k.opts.DrainTimeout, Faults: k.opts.Injector,
		Schedules: k.Service, Background: k.Service,
		BackgroundGrace: k.opts.BackgroundGrace, BackgroundTimeout: k.opts.BackgroundTimeout,
	}
	if k.opts.BackgroundGrace >= 0 {
		cfg.Devices = k.Stores.Dir
	}
	if k.Notifier != nil {
		cfg.Notify = k.Notifier
	}
	return cfg
}

// ControllerConfig 返回沙箱控制器配置。
func (k *Kernel) ControllerConfig(id string, provider sandbox.Provider, idle *workqueue.IdleGate) *sandbox.Controller {
	return &sandbox.Controller{
		ID: id, Queue: k.Stores.SandboxQueue, Hub: k.Hub, Provider: provider,
		Activity: k.Stores.Activity, Ledger: k.Stores.Ledger, Artifacts: k.Artifacts, Clock: k.opts.Clock, Logger: k.opts.Logger,
		Lifecycle: &lifecycle.Guard{Index: k.Stores.Index, Deletions: k.Stores.Deletions}, Idle: idle, Meter: k.opts.Meter,
		LeaseTTL: k.opts.LeaseTTL, Heartbeat: k.opts.LeaseTTL / 3, Tracer: k.opts.Tracer,
	}
}

// Janitor 返回纯 L0 垃圾回收与生命周期清理器。
func (k *Kernel) Janitor(id string, provider sandbox.Provider, retention map[string]lifecycle.Retention, usageRetention time.Duration) *janitor.Janitor {
	workspaces := sandbox.Workspaces{Queue: k.Stores.SandboxQueue, Provider: provider, Activity: k.Stores.Activity}
	return &janitor.Janitor{
		ID: id, Queue: k.Stores.JanitorQueue, Outbox: k.Stores.Outbox, Service: k.Service, Store: k.Store,
		Data: SessionData(k.Stores, workspaces, k.Artifacts), Artifacts: k.Artifacts,
		Workspaces: workspaces, Inbox: k.Stores.Inbox, Nodes: k.Stores.Dir, Ledger: k.Stores.Ledger,
		Queues: map[string]workqueue.Queue{"sessions": k.Stores.Queue, "sandboxes": k.Stores.SandboxQueue, "janitor": k.Stores.JanitorQueue},
		Index:  k.Stores.Index, Deletions: k.Stores.Deletions, Retention: retention, Clock: k.opts.Clock, Logger: k.opts.Logger,
		LeaseTTL: k.opts.LeaseTTL, Usage: k.Stores.Usage, UsageRetention: usageRetention, Presence: k.Stores.Presence,
		EndUserGrace: k.opts.EndUserGrace, EndUserData: k.EndUserData, ReapModelStreams: k.ModelGateway.ReapStreams,
	}
}

// FeedSource 返回网关共享事件流读者配置。
func (k *Kernel) FeedSource() feed.Source {
	return feed.Source{
		Log: k.Stores.Log, Live: k.opts.Live, Deletions: k.Stores.Deletions,
		Hub: &feed.Hub{Log: k.Stores.Log, Tracer: k.opts.Tracer}, Tracer: k.opts.Tracer,
	}
}

// HTTPServer 返回纯 L0 HTTP 网关服务（不含 /v1/memories、/v1/oneshots 业务实现或 /console）。
func (k *Kernel) HTTPServer() *httpapi.Server {
	var jwks http.Handler
	if k.opts.KernelKeys != nil {
		jwks = k.opts.KernelKeys.JWKSHandler()
	}
	return &httpapi.Server{
		Outbox:               k.Stores.Outbox,
		OutboxTokens:         k.opts.OutboxTokens,
		Auth:                 k.opts.Auth,
		ClientAccess:         k.opts.ClientAccess,
		Service:              k.Service,
		ModelEndpoint:        k.LoopModels,
		KernelJWKS:           jwks,
		ExecutionNegotiation: decider.StandardProfile(decider.TierL0Mediated).HTTPHandler(),
		ExecutionOptions:     k.ExecutionOptions,
		Live:                 k.opts.Live,
		Nodes:                k.Stores.Dir,
		Artifacts:            k.Artifacts,
		Targets:              k.opts.Targets,
		Grants:               k.Grants,
		Usage:                k.Stores.Usage,
		Feeds:                &feed.Hub{Log: k.Stores.Log, Tracer: k.opts.Tracer},
		Faults:               k.opts.Injector,
		Speech:               k.Speech,
		Logger:               k.opts.Logger,
	}
}

type kernelExecutionAdapter struct {
	kernel *Kernel
}

func (a kernelExecutionAdapter) ExecutionRoot(ctx context.Context, st *session.State, id string) (string, *v1.ExecutionCallBudget, error) {
	budget := &v1.ExecutionCallBudget{Version: 1}
	if n, ok := a.kernel.opts.ManagedCallLimits[st.Created.BusinessLine]; ok {
		budget.Limit = &n
	}
	if t, err := a.kernel.targets.resolve(st.Created.GetBusinessLine(), st.Agent); err == nil && t.CallBudgetLimit != nil {
		lim := *t.CallBudgetLimit
		if budget.Limit == nil || lim < *budget.Limit {
			budget.Limit = &lim
		}
	}
	parent := st.Created.GetParent()
	if parent == nil {
		return id, budget, nil
	}
	p, err := a.kernel.Service.Load(ctx, parent.SessionId)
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

func (a kernelExecutionAdapter) BuildDecideRequest(ctx context.Context, st *session.State, execID string) (*v1.DecideRequest, error) {
	opts, err := a.kernel.ExecutionOptions(ctx, st)
	if err != nil {
		return nil, err
	}
	return a.kernel.Service.BuildDecideRequest(ctx, st, execID, opts)
}

func (a kernelExecutionAdapter) SubmitProposal(ctx context.Context, sid string, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
	return a.kernel.Service.SubmitProposal(ctx, sid, p, nil)
}

func (a kernelExecutionAdapter) DispatchPendingEffect(ctx context.Context, st *session.State, execID, runID string, attempt uint32) (bool, error) {
	return a.kernel.DispatchPendingEffect(ctx, st, execID, runID, attempt)
}
