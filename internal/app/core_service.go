package app

import (
	"context"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/askuser"
	"yanshi/internal/agent/card"
	l1memory "yanshi/internal/agent/memory"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/app/memorycompat"
	"yanshi/internal/artifact"
	"yanshi/internal/capability"
	"yanshi/internal/consent"
	"yanshi/internal/delegation"
	"yanshi/internal/faults"
	"yanshi/internal/memory"
	"yanshi/internal/node"
	"yanshi/internal/notify"
	"yanshi/internal/runtime"
	"yanshi/internal/sandbox"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
)

func (c *Core) initPlatform() {
	stores, opts := &c.Stores, &c.opts
	c.Store = &session.Store{Log: stores.Log, Waking: stores.Waking, IDs: opts.IDs("id"), Clock: opts.Clock,
		Snapshots: stores.Snapshots, Deletions: stores.Deletions, Outbox: stores.Outbox, Interactions: stores.Interactions}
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
	var dir node.Directory = stores.Dir
	if opts.Injector != nil {
		dir = faults.Directory{Directory: dir, Injector: opts.Injector}
	}
	c.Catalog = &capability.Catalog{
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
}

func (c *Core) initService() {
	stores, opts := &c.Stores, &c.opts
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
	moderator := opts.Moderator
	if opts.Injector != nil {
		moderator = faults.Moderator{Next: moderator, Injector: opts.Injector}
	}
	c.Service = &service.Service{
		Store: c.Store, Index: stores.Index, Deletions: stores.Deletions, Janitor: stores.JanitorQueue,
		SessionKeySecret: opts.SessionKeySecret, SelectCreationVersion: opts.creationVersion,
		Agents: opts.Agents, AgentAccess: opts.DefinitionAccess, Nodes: c.Dispatch, CallPresence: stores.Presence,
		InteractionView: service.InteractionView{
			CheckAction: card.CheckAction, ActionText: card.ActionText,
			RenderAnswer: askuser.RenderAnswer, AttachmentAnswer: askuser.AttachmentAnswer,
		},
		InputAcceptances: stores.InputAcceptances, Interactions: stores.Interactions,
		DisableInputBackfill: opts.DisableInputBackfill,
		ExecutionTransaction: opts.ExecutionTransaction, KernelKeys: opts.KernelKeys,
		ProposalReceipts: stores.ProposalReceipts, Effects: stores.Effects,
		EffectApproval: opts.EffectApproval, ResolveEffect: opts.ResolveEffect,
		Summaries: stores.Summaries, Revocations: stores.Revocations, RevocationChecker: opts.Revocations,
		Budgets: stores.Budgets, Quotas: opts.Quotas, Tiers: tiers,
		Consents: consents, HealthEnabled: opts.HealthAllowed,
		SourceWrite: memory.SourceVerifier{Classify: l1memory.SourceLabels},
		Moderator:   moderator, Artifacts: c.Artifacts, Tracer: opts.Tracer,
	}
	if opts.Agents != nil {
		c.Service.CapabilityScope = func(ctx context.Context, st *session.State) ([]*v1.CapabilityVersion, error) {
			return runtime.AvailableCapabilityScope(ctx, c.Catalog, opts.Agents, st)
		}
	}
}

// 委托和设备结果都回到同一个 Service，必须在它和策略装配完成后再建立回调。
func (c *Core) connectCapabilities() {
	stores, opts := &c.Stores, &c.opts
	local := opts.Local
	if local == nil {
		local = []capability.Capability{capability.ClockNow(opts.Clock), card.New(func(ctx context.Context, sid, id string) error {
			_, err := c.Artifacts.Stat(ctx, sid, id)
			return err
		})}
	}
	local = append(append([]capability.Capability{}, local...), c.Memory.Capabilities()...)
	c.Catalog.Local = capability.NewRegistry(append(local, c.Service.ScheduleCapability())...)
	c.Delegator.Service = c.Service
	// 设备结果经 Service 写入：调用已转入后台时，结果是一条输入（ADR-0035）。
	c.Hub.Results = c.Service
	c.Hub.LateResults = c.Service
	c.Hub.Queue = stores.Queue
}
