package wiring

import (
	"context"
	"maps"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 保留装配入口的名称，目录契约与策略由 authority 统一维护。
type (
	ApprovalMode          = authority.ApprovalMode
	AdapterLookup         = authority.AdapterLookup
	AdapterRegistration   = authority.AdapterRegistration
	TrustedAdapterCatalog = authority.TrustedAdapterCatalog
	StaticAdapterCatalog  = authority.StaticAdapterCatalog
	AdapterServices       = authority.AdapterServices
	EffectAdapterFactory  = authority.EffectAdapterFactory
)

const (
	ApprovalModeUnspecified = authority.ApprovalModeUnspecified
	ApprovalModeAlways      = authority.ApprovalModeAlways
	ApprovalModeTaintGated  = authority.ApprovalModeTaintGated
	ApprovalModeExempt      = authority.ApprovalModeExempt
)

var (
	ErrAdapterNotFound              = authority.ErrAdapterNotFound
	ErrAdapterDestinationMismatch   = authority.ErrAdapterDestinationMismatch
	ErrAdapterVersionMismatch       = authority.ErrAdapterVersionMismatch
	ErrAmbiguousAdapterRegistration = authority.ErrAmbiguousAdapterRegistration
	ErrInvalidAdapterRegistration   = authority.ErrInvalidAdapterRegistration
)

func NewStaticAdapterCatalog(regs ...AdapterRegistration) (*StaticAdapterCatalog, error) {
	return authority.NewStaticAdapterCatalog(regs...)
}

func ValidateAdapterRegistration(reg AdapterRegistration) error {
	return authority.ValidateAdapterRegistration(reg)
}

// WithAdapterPolicy 将受信目录与附加约束一起装配，后者只能收紧目录策略。
func (o Options) WithAdapterPolicy(catalog TrustedAdapterCatalog, tighten service.EffectPolicyResolver) Options {
	// 缺少目录时也按空目录收紧，不能退回完全替换解析器的模式。
	if catalog == nil {
		catalog = &StaticAdapterCatalog{}
	}
	o.AdapterCatalog, o.ResolveEffect = catalog, tighten
	return o
}

func (k *Kernel) ResolveEffect(ctx context.Context, st *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
	return k.Authority.ResolveEffect(ctx, st, intent)
}

func (k *Kernel) findCatalogTool(ctx context.Context, st *session.State, capID, capVer, recipient string) (capability.Tool, bool, error) {
	return k.Authority.FindCatalogTool(ctx, st, capID, capVer, recipient)
}

func (k *Kernel) checkChildDelegationLimits(ctx context.Context, st *session.State, excludeEffectID string) error {
	return k.Authority.CheckChildDelegationLimits(ctx, st, excludeEffectID)
}

func (k *Kernel) initAdapterFactories() {
	services := AdapterServices{RecordEvidence: k.Service.RecordEffectEvidence}
	k.opts.EffectAdapters = services.BuildClients(k.opts.EffectAdapters, k.opts.EffectAdapterFactories)
}

func (k *Kernel) serviceAuthority(svc *service.Service) service.AuthorityDependencies {
	opts := &k.opts
	approval := opts.Security.EffectApproval
	if approval.Clock == nil {
		approval.Clock = k.Store.Clock
	}
	if approval.IDs == nil {
		approval.IDs = k.Store.IDs
	}
	if approval.Artifacts == nil {
		approval.Artifacts = k.Stores.ArtifactMeta
	}
	k.Authority = &authority.Resolver{
		Clock: opts.Clock, Catalog: k.Catalog, AdapterCatalog: opts.AdapterCatalog,
		Targets: k.targets, TargetRegistry: opts.Targets, Policy: k.disclosurePolicy(svc),
		CurrentScope: svc.CurrentCapabilityScope, Effects: k.Stores.Effects,
	}
	// 配有工厂时也须收紧策略，即使客户端尚未构造。
	hasAdapters := opts.EffectAdapters != nil || len(opts.EffectAdapterFactories) > 0
	deps := service.AuthorityDependencies{
		Policy: k.Authority.Policy, KernelKeys: opts.Security.KernelKeys, EffectApproval: approval,
		ResolveEffect:  k.Authority.WrapEffectPolicyResolver(opts.ResolveEffect, hasAdapters),
		ApprovalFields: maps.Clone(opts.ApprovalFields),
	}
	if opts.Targets != nil || opts.AdapterCatalog != nil {
		deps.CapabilityScope = k.Authority.CapabilityScope
	}
	return deps
}
