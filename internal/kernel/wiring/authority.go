package wiring

import (
	"context"
	"maps"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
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

func (k *Kernel) ResolveEffect(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
	return k.Authority.ResolveEffect(ctx, st, intent)
}

func (k *Kernel) findCatalogTool(ctx context.Context, st *session.State, capID, capVer, recipient string) (capability.Tool, bool, error) {
	return k.Authority.FindCatalogTool(ctx, st, capID, capVer, recipient)
}

func (k *Kernel) checkChildDelegationLimits(ctx context.Context, st *session.State, excludeEffectID string) error {
	return k.Authority.CheckChildDelegationLimits(ctx, st, excludeEffectID)
}

func (k *Kernel) configureEffectPolicyResolver() {
	k.Service.ResolveEffect = k.Authority.WrapEffectPolicyResolver(k.opts.ResolveEffect, k.opts.EffectAdapters != nil)
}

func (k *Kernel) initAdapterFactories() {
	services := AdapterServices{RecordEvidence: k.Service.RecordEffectEvidence}
	k.opts.EffectAdapters = services.BuildClients(k.opts.EffectAdapters, k.opts.EffectAdapterFactories)
}

func (k *Kernel) initEffects() {
	stores, opts := &k.Stores, &k.opts
	k.Authority = &authority.Resolver{
		Clock: opts.Clock, Catalog: k.Catalog, AdapterCatalog: opts.AdapterCatalog,
		Targets: k.targets, TargetRegistry: opts.Targets, AcceptRelay: opts.Security.AcceptRelay,
		CurrentScope: k.Service.CurrentCapabilityScope,
	}
	if opts.Targets != nil || opts.AdapterCatalog != nil {
		k.Service.CapabilityScope = k.Authority.CapabilityScope
	}
	if len(opts.ApprovalFields) > 0 {
		k.Service.ApprovalFields = maps.Clone(opts.ApprovalFields)
	}
	k.initAdapterFactories()
	k.configureEffectPolicyResolver()
	if stores.Effects == nil {
		return
	}
	if stores.Budgets != nil {
		stores.Effects = budgetReconcileEffects{Effects: stores.Effects, holdUnknown: k.Service.HoldUnknownEffectBudget}
	}
	stores.Effects = disclosureEffects{Effects: stores.Effects, checkRetry: k.Service.AuthorizeEffectRetry}
	k.Service.Effects = stores.Effects
	k.Authority.Effects = stores.Effects
}
