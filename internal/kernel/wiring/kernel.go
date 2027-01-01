package wiring

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/janitor"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// SecurityOptions 汇集身份校验、密钥与统一外部策略配置。
type SecurityOptions struct {
	RequireControlledDispatch bool

	Auth             auth.Verifier
	ClientAccess     auth.ClientAccessPolicy
	SessionKeySecret []byte
	KernelKeys       *auth.KernelKeyring
	OutboxTokens     *outbox.TokenCodec
	NodeAuth         node.Authenticator
	EffectApproval   effect.Approval
	ExternalPolicy   spipolicy.Evaluator
	WatchAuthority   policy.AuthorityWatcher
	IdentityDomain   func(businessLine string) (domain string, known bool)
}

// LimitOptions 汇集并发、超时与生命周期边界配置。
type LimitOptions struct {
	DefaultTimeout    time.Duration
	NodeCacheTTL      time.Duration
	EndUserGrace      time.Duration
	LeaseTTL          time.Duration
	DrainTimeout      time.Duration
	EffectCallTimeout time.Duration
	DisableSchedules  bool
}

// ObservabilityOptions 汇集日志、追踪与实时总线配置。
type ObservabilityOptions struct {
	Logger *slog.Logger
	Tracer *tracing.Tracer
	Live   live.Bus
}

// Options 是装配纯 L0 内核对象图的配置输入（零业务/L1/Gateway 依赖）。
type Options struct {
	Clock                  clock.Clock
	IDs                    func(prefix string) ids.Generator
	Targets                target.Registry
	HTTPClient             *http.Client
	Blobs                  artifact.BlobStore
	Local                  []capability.Capability
	AdapterCatalog         TrustedAdapterCatalog
	EffectAdapters         map[string]effect.AdapterClient
	EffectAdapterFactories map[string]EffectAdapterFactory
	ApprovalFields         map[string]func(*v1.EffectIntent) ([]string, error)
	ResolveEffect          service.EffectPolicyResolver
	ExecutionTarget        func(ctx context.Context, st *session.State, capabilityID string) (recipient, resource string, err error)

	// ExecutionMandatory 在远端决策和提案提交时校验强制约束。声明强制约束的目标必须配置。
	ExecutionMandatory v1.MandatoryValidator

	// EndUserData 追加自定义终端用户数据持有者，在 DeleteEndUser 时随内置持有者一并清理。
	EndUserData []lifecycle.EndUserHolder

	Admission     service.AdmissionOptions
	Security      SecurityOptions
	Limits        LimitOptions
	Observability ObservabilityOptions
}

// Kernel 是纯 L0 内核对象图，零 L2/L3 依赖。
type Kernel struct {
	Stores      Stores
	Store       *session.Store
	Artifacts   *artifact.Service
	Hub         *node.Hub
	Catalog     *capability.Catalog
	Authority   *authority.Resolver
	Delegator   *delegation.Delegator
	Dispatch    *delegation.Router
	Service     *service.Service
	EndUserData []lifecycle.EndUserHolder

	targets targetDirectory
	opts    Options
}

type hubDispatcher struct{ hub *node.Hub }

func (d hubDispatcher) Dispatch(ctx context.Context, endUser, nodeID string, inv *v1.DispatchInvoke, _ workqueue.Class) error {
	return d.hub.Dispatch(ctx, endUser, nodeID, inv)
}

func (d hubDispatcher) Cancel(ctx context.Context, endUser, nodeID, callID string) error {
	return d.hub.Cancel(ctx, endUser, nodeID, callID)
}

// New 用于依赖已知的测试与模拟环境，装配错误视为编程错误。服务端启动使用 Build。
func New(stores Stores, opts Options) *Kernel {
	k, err := Build(stores, opts)
	if err != nil {
		panic(err)
	}
	return k
}

// Build 在发布对象图或向适配器交付回调前校验运行依赖。
func Build(stores Stores, opts Options) (*Kernel, error) {
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	if opts.Limits.EndUserGrace <= 0 {
		opts.Limits.EndUserGrace = lifecycle.DefaultEndUserGrace
	}
	if opts.IDs == nil {
		opts.IDs = func(string) ids.Generator { return ids.Random() }
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = defaultTargetHTTPClient
	}
	k := &Kernel{
		Stores:  stores,
		opts:    opts,
		targets: targetDirectory{reg: opts.Targets, http: httpClient, clock: opts.Clock, logger: opts.Observability.Logger, mandatory: opts.ExecutionMandatory},
	}
	k.initPlatform()
	k.registerEndUserData()
	if err := k.initService(); err != nil {
		return nil, err
	}
	k.connectCapabilities()
	k.initAdapterFactories()
	return k, nil
}

// Options 返回内核当前装配选项的只读副本（供 L2 gateway 装配使用）。
func (k *Kernel) Options() Options { return k.opts }

func (k *Kernel) now() time.Time { return k.opts.Clock.Now() }

func (k *Kernel) initPlatform() {
	stores, opts := &k.Stores, &k.opts
	k.Store = &session.Store{
		Log: stores.Log, Waking: stores.Waking, IDs: opts.IDs("id"), Clock: opts.Clock,
		Snapshots: stores.Snapshots, Deletions: stores.Deletions, Outbox: stores.Outbox, Interactions: stores.Interactions,
		Archives: stores.Archives, Blobs: opts.Blobs,
	}
	if stores.ArtifactMeta != nil || opts.Blobs != nil {
		k.Artifacts = &artifact.Service{Meta: stores.ArtifactMeta, Blobs: opts.Blobs, IDs: opts.IDs("art"), Clock: opts.Clock, Deletions: stores.Deletions}
	}
	var nextDispatch delegation.Dispatcher
	if stores.Dir != nil || stores.Inbox != nil {
		k.Hub = &node.Hub{
			Dir: stores.Dir, Inbox: stores.Inbox, Store: k.Store, Auth: opts.Security.NodeAuth,
			Deletions: stores.Deletions, Clock: opts.Clock, Logger: opts.Observability.Logger, Tracer: opts.Observability.Tracer,
		}
		nextDispatch = hubDispatcher{hub: k.Hub}
	}
	k.Catalog = &capability.Catalog{Nodes: stores.Dir, Agents: k.targets, DefaultTimeout: opts.Limits.DefaultTimeout, NodeCacheTTL: opts.Limits.NodeCacheTTL, Clock: opts.Clock}
	k.Delegator = &delegation.Delegator{Artifacts: k.Artifacts, Logger: opts.Observability.Logger, Tracer: opts.Observability.Tracer}
	k.Dispatch = &delegation.Router{Next: nextDispatch, Delegator: k.Delegator}
}

func (k *Kernel) initService() error {
	stores, opts := &k.Stores, &k.opts
	// 策略回查与重试授权引用同一接收者。只绑定方法，校验完成前不调用或对外发布。
	svc := new(service.Service)
	tx := stores.BuildSessionTx()
	if stores.Effects != nil {
		stores.Effects = disclosureEffects{Effects: stores.Effects, checkRetry: svc.AuthorizeEffectRetry}
	}
	var artifacts service.ArtifactStore
	if k.Artifacts != nil {
		artifacts = k.Artifacts
	}
	*svc = service.Service{
		Store: k.Store, Targets: k.targets, Tracer: opts.Observability.Tracer,
		InputAcceptances: stores.InputAcceptances, Interactions: stores.Interactions, Artifacts: artifacts,
		SessionKeySecret: opts.Security.SessionKeySecret, EffectCallTimeout: opts.Limits.EffectCallTimeout,
		ExecutionDependencies: service.ExecutionDependencies{SessionTx: tx, ProposalReceipts: stores.ProposalReceipts, Effects: stores.Effects},
		AuthorityDependencies: k.serviceAuthority(svc), AdmissionOptions: opts.Admission,
		Nodes: k.Dispatch, CancelChild: k.cancelChild, Index: stores.Index, Deletions: stores.Deletions, Janitor: stores.JanitorQueue,
		EndUserData: func() []lifecycle.EndUserHolder { return k.EndUserData },
	}
	if err := svc.ValidateRuntimeDependencies(); err != nil {
		return err
	}
	k.Service = svc
	k.Delegator.Policy = svc.Policy
	k.Delegator.Service = svc
	return nil
}

func (k *Kernel) disclosurePolicy(svc *service.Service) *policy.Evaluator {
	stores, opts := &k.Stores, &k.opts
	evaluator := &policy.Evaluator{
		Clock:          opts.Clock,
		External:       opts.Security.ExternalPolicy,
		WatchAuthority: opts.Security.WatchAuthority,
		IsUnavailable:  stores.IsUnavailable,
	}
	if stores.ArtifactMeta != nil {
		evaluator.ArtifactBlocked = k.Artifacts.Stat
		evaluator.CheckSnapshotSource = svc.CheckSnapshotSource
	}
	if evaluator.WatchAuthority == nil {
		evaluator.WatchAuthority = stores.authorityWatcher()
	}
	return evaluator
}

func (k *Kernel) registerEndUserData() {
	if k.Hub != nil {
		k.EndUserData = append(k.EndUserData,
			lifecycle.EndUserHolder{Name: "nodes", Delete: func(ctx context.Context, bl, eu string) error {
				if k.Hub.Dir == nil {
					return nil
				}
				return k.Hub.DeleteEndUser(ctx, bl, eu)
			}},
		)
	}
	for _, h := range k.opts.EndUserData {
		if h.Delete == nil {
			h.Delete = func(context.Context, string, string) error {
				return errors.New("end_user_holder: missing delete callback")
			}
		}
		k.EndUserData = append(k.EndUserData, h)
	}
}

func (k *Kernel) connectCapabilities() {
	stores, opts := &k.Stores, &k.opts
	local := slices.Clone(opts.Local)
	if len(local) == 0 {
		local = []capability.Capability{capability.ClockNow(opts.Clock)}
	}
	if !opts.Limits.DisableSchedules {
		local = append(local, newScheduleCapability(k.Service, opts.Clock))
	}
	k.Catalog.Local = capability.NewRegistry(local...)
	if k.Hub != nil {
		k.Hub.Results = k.Service
		k.Hub.LateResults = k.Service
		k.Hub.Queue = stores.Queue
	}
}

func (k *Kernel) cancelChild(ctx context.Context, parentSession, effectID, endUser string) error {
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

// Janitor 返回纯 L0 垃圾回收与生命周期清理器。
func (k *Kernel) Janitor(id string, retention map[string]lifecycle.Retention) *janitor.Janitor {
	var outboxSafety func(context.Context) (time.Duration, error)
	if reader, ok := k.Stores.Outbox.(interface {
		Stats(context.Context) (storage.OutboxStats, error)
	}); ok {
		outboxSafety = func(ctx context.Context) (time.Duration, error) {
			st, err := reader.Stats(ctx)
			return st.OldestTransaction, err
		}
	}
	return &janitor.Janitor{
		ID: id, Queue: k.Stores.JanitorQueue, Outbox: k.Stores.Outbox, Service: k.Service, Store: k.Store,
		Data: SessionData(k.Stores, k.Artifacts), Artifacts: k.Artifacts,
		Inbox: k.Stores.Inbox, Nodes: k.Stores.Dir,
		WorkQueue: k.Stores.Queue,
		Index:     k.Stores.Index, Deletions: k.Stores.Deletions, Retention: retention, Clock: k.opts.Clock, Logger: k.opts.Observability.Logger,
		LeaseTTL: k.opts.Limits.LeaseTTL, EndUserGrace: k.opts.Limits.EndUserGrace, EndUserData: k.EndUserData,
		OutboxSafety: outboxSafety,
	}
}

// FeedSource 返回网关共享事件流读者配置。
func (k *Kernel) FeedSource() feed.Source {
	var watch policy.AuthorityWatcher
	if k.Service != nil && k.Service.Policy != nil {
		watch = k.Service.Policy.WatchAuthority
	}
	return feed.Source{
		Log: k.Store.History(), Live: k.opts.Observability.Live, Deletions: k.Stores.Deletions,
		WatchAuthority: watch, Clock: k.opts.Clock,
		Hub: &feed.Hub{Log: k.Store.History(), Tracer: k.opts.Observability.Tracer}, Tracer: k.opts.Observability.Tracer,
	}
}
