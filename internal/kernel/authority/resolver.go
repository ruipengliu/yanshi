package authority

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type TargetLookup interface {
	Resolve(businessLine string, ref *v2.TargetRef) (*target.Target, error)
}

// Resolver 只依赖目录与当前授权查询，不持有整个服务或装配对象。
type Resolver struct {
	Clock          clock.Clock
	Catalog        *capability.Catalog
	AdapterCatalog TrustedAdapterCatalog
	Targets        TargetLookup
	TargetRegistry target.Registry
	Effects        effect.Effects
	CurrentScope   func(context.Context, *session.State) (policy.CapabilityScope, error)
	AcceptRelay    policy.RelayPolicy
}

const defaultCapabilityIdempotencyWindowSeconds uint32 = 300

// ResolveEffect 为纯 L0 内核提供全量效果策略路由器：覆盖 OUTPUT、CAPABILITY（本地/MCP/沙箱/Node/远端适配器）、
// INTERACTION、SCHEDULE、CHILD_EXECUTION 与 CANCEL 全部 6 类意图，并遵循 Fail-closed 安全门控。
func (r *Resolver) ResolveEffect(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
	if st == nil || st.Created == nil || intent == nil {
		return service.EffectPolicy{}, service.ErrInvalid
	}
	if r.Clock == nil {
		return service.EffectPolicy{}, service.ErrExecutionConfiguration
	}
	now := r.Clock.Now()
	if intent.Kind == v2.EffectKind_EFFECT_KIND_CAPABILITY {
		if intent.CapabilityId == "" || intent.CapabilityVersion == "" || intent.Recipient == "" || intent.Resource == "" {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		if pol, handled, err := r.resolveTrustedAdapterEffect(ctx, st, intent, now); handled {
			return pol, err
		}
	}
	rules, err := r.resolveBuiltinEffect(ctx, st, intent, now)
	if err != nil {
		return service.EffectPolicy{}, err
	}
	return r.applyAcceptRelay(ctx, st, intent, rules)
}

func (r *Resolver) resolveBuiltinEffect(ctx context.Context, st *session.State, intent *v2.EffectIntent, now time.Time) (service.EffectPolicy, error) {
	bl := st.Created.GetBusinessLine()
	switch intent.GetKind() {
	case v2.EffectKind_EFFECT_KIND_OUTPUT:
		if intent.GetRecipient() == "" || intent.GetResource() == "" ||
			intent.GetSafetyProjection() == nil || len(intent.GetSafetyProjection().GetTexts()) == 0 ||
			(intent.GetCapabilityId() != "" && intent.GetCapabilityId() != "output") ||
			(intent.GetCapabilityVersion() != "" && intent.GetCapabilityVersion() != "v1") {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		return service.EffectPolicy{
			ExitKind:                policy.ExitReplyArtifact,
			LocalDestination:        true,
			DestinationBusinessLine: bl,
			AdapterID:               effect.OutputAdapterID,
			AllowWithoutApproval:    true,
			AllowUntrusted:          true,
			ReconcileUntil:          now.Add(time.Hour),
			Capability: &v2.AdapterCapabilitySpec{
				CapabilityId:         "output",
				CapabilityVersion:    "v1",
				CanonicalizerVersion: "jcs",
			},
		}, nil

	case v2.EffectKind_EFFECT_KIND_INTERACTION:
		if intent.GetRecipient() == "" || intent.GetResource() == "" {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		return service.EffectPolicy{
			ExitKind:                policy.ExitInteractionCard,
			LocalDestination:        true,
			DestinationBusinessLine: bl,
			AdapterID:               effect.InteractionAdapterID,
			AllowWithoutApproval:    true,
			AllowUntrusted:          true,
			ReconcileUntil:          now.Add(24 * time.Hour),
			Capability: &v2.AdapterCapabilitySpec{
				CapabilityId:         cmp.Or(intent.GetCapabilityId(), "interaction"),
				CapabilityVersion:    cmp.Or(intent.GetCapabilityVersion(), "v1"),
				CanonicalizerVersion: "jcs",
			},
		}, nil

	case v2.EffectKind_EFFECT_KIND_SCHEDULE:
		if intent.GetRecipient() == "" || intent.GetResource() == "" {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		return service.EffectPolicy{
			ExitKind:                policy.ExitMemoryScheduleWrite,
			LocalDestination:        true,
			DestinationBusinessLine: bl,
			AdapterID:               effect.ScheduleAdapterID,
			AllowWithoutApproval:    true,
			ReconcileUntil:          now.Add(time.Hour),
			Capability: &v2.AdapterCapabilitySpec{
				CapabilityId:         cmp.Or(intent.GetCapabilityId(), "schedule"),
				CapabilityVersion:    cmp.Or(intent.GetCapabilityVersion(), "v1"),
				CanonicalizerVersion: "jcs",
				AllowedDataLabels:    []string{policy.UntrustedExternal},
			},
		}, nil

	case v2.EffectKind_EFFECT_KIND_CHILD_EXECUTION:
		if intent.GetRecipient() == "" || intent.GetResource() == "" {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		if err := r.CheckChildDelegationLimits(ctx, st, ""); err != nil {
			return service.EffectPolicy{}, err
		}
		return service.EffectPolicy{
			ExitKind:                policy.ExitCapabilityAdapter,
			LocalDestination:        true,
			DestinationBusinessLine: bl,
			AdapterID:               effect.ChildExecutionAdapterID,
			AllowWithoutApproval:    true,
			AllowUntrusted:          true,
			ReconcileUntil:          now.Add(time.Hour),
			Capability: &v2.AdapterCapabilitySpec{
				CapabilityId:         cmp.Or(intent.GetCapabilityId(), "child_execution"),
				CapabilityVersion:    cmp.Or(intent.GetCapabilityVersion(), "v1"),
				CanonicalizerVersion: "jcs",
				AllowedDataLabels:    []string{policy.UntrustedExternal},
			},
		}, nil

	case v2.EffectKind_EFFECT_KIND_CANCEL:
		if intent.GetRecipient() == "" || intent.GetResource() == "" {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		var fromParams string
		if len(intent.GetParamsJson()) > 0 {
			var p struct {
				TargetEffectID string `json:"target_effect_id"`
			}
			if err := json.Unmarshal(intent.GetParamsJson(), &p); err != nil {
				return service.EffectPolicy{}, service.ErrInvalid
			}
			fromParams = p.TargetEffectID
		}
		targetID := intent.GetTargetEffectId()
		if targetID != "" && fromParams != "" && targetID != fromParams {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		if targetID == "" {
			targetID = fromParams
		}
		if targetID == "" {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		return service.EffectPolicy{
			ExitKind:                policy.ExitCapabilityAdapter,
			LocalDestination:        true,
			DestinationBusinessLine: bl,
			AdapterID:               effect.CancelAdapterID,
			AllowWithoutApproval:    true,
			AllowUntrusted:          true,
			ReconcileUntil:          now.Add(time.Hour),
			Capability: &v2.AdapterCapabilitySpec{
				CapabilityId:         cmp.Or(intent.GetCapabilityId(), "cancel"),
				CapabilityVersion:    cmp.Or(intent.GetCapabilityVersion(), "v1"),
				CanonicalizerVersion: "jcs",
				AllowedDataLabels:    []string{policy.UntrustedExternal},
			},
		}, nil

	case v2.EffectKind_EFFECT_KIND_CAPABILITY:
		return r.resolveCatalogToolEffect(ctx, st, intent, now)

	default:
		return service.EffectPolicy{}, fmt.Errorf("%w: unsupported effect kind %s", service.ErrInvalid, intent.GetKind())
	}
}

// FindCatalogTool 在当前授权范围内按版本、能力及接收方查找工具。
func (r *Resolver) FindCatalogTool(ctx context.Context, st *session.State, capID, capVer, recipient string) (capability.Tool, bool, error) {
	if st == nil || r.Catalog == nil || r.Targets == nil {
		return capability.Tool{}, false, nil
	}
	t, err := r.Targets.Resolve(st.Created.GetBusinessLine(), st.Target)
	if err != nil {
		return capability.Tool{}, false, nil
	}
	tools, err := runtime.DispatchableExecutionTools(ctx, r.Catalog, st, t, r.CurrentScope)
	if err != nil {
		return capability.Tool{}, false, err
	}
	for _, tool := range tools {
		if capVer != "" && runtime.ToolVersion(tool).GetCapabilityVersion() != capVer {
			continue
		}
		if tool.NodeID != "" {
			if tool.NodeID == recipient && (tool.Spec.Name == capID || tool.Capability == capID) {
				return tool, true, nil
			}
			continue
		}
		if tool.Spec.Name == capID && (tool.Spec.ApprovalRecipient == "" || tool.Spec.ApprovalRecipient == recipient) {
			return tool, true, nil
		}
	}
	return capability.Tool{}, false, nil
}

// CheckChildDelegationLimits 复查委托深度与并发数，派发复核时排除当前效果。
func (r *Resolver) CheckChildDelegationLimits(ctx context.Context, st *session.State, excludeEffectID string) error {
	if st == nil || r.Targets == nil {
		return fmt.Errorf("%w: delegation_unavailable", service.ErrInvalid)
	}
	t, err := r.Targets.Resolve(st.Created.GetBusinessLine(), st.Target)
	if err != nil || t == nil {
		return fmt.Errorf("%w: delegation_unavailable", service.ErrInvalid)
	}
	if depth := len(st.Created.GetParent().GetAncestors()) + 2; depth > t.Delegation.MaxDepth {
		return fmt.Errorf("%w: delegation_depth_exceeded (%d > %d)", service.ErrInvalid, depth, t.Delegation.MaxDepth)
	}
	open := 0
	if r.Effects != nil {
		for effID, track := range st.EffectStates.All {
			if effID == excludeEffectID ||
				track.OutcomeKnowledge != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
				track.CancelDisposition != v2.CancelDisposition_CANCEL_DISPOSITION_NONE {
				continue
			}
			row, getErr := r.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: effID})
			if getErr != nil {
				if errors.Is(getErr, effect.ErrNotFound) {
					continue
				}
				return getErr
			}
			if row.AdapterID == effect.ChildExecutionAdapterID {
				open++
			}
		}
	}
	if open >= t.Delegation.MaxFanout {
		return fmt.Errorf("%w: delegation_fanout_exceeded (%d >= %d)", service.ErrInvalid, open, t.Delegation.MaxFanout)
	}
	return nil
}

// SupportsCatalogRetry 只有声明幂等的本地工具可按目录重投。
func SupportsCatalogRetry(tool capability.Tool) bool {
	return tool.Local != nil && tool.NodeID == "" && tool.Spec.Idempotent && !capname.IsMCP(tool.Spec.Name)
}

// CapabilityScope 合并目标的工具与适配器版本，供服务计算祖先授权交集。
func (r *Resolver) CapabilityScope(ctx context.Context, st *session.State) ([]*v2.CapabilityVersion, error) {
	tools, err := runtime.AvailableCapabilityScope(ctx, r.Catalog, r.TargetRegistry, st)
	if err != nil || r.AdapterCatalog == nil || st == nil {
		return tools, err
	}
	adapters, err := r.availableAdapterCapabilities(ctx, st)
	if err != nil {
		return nil, err
	}
	// 受信目录按能力名接管所有版本，避免向决策器公布无法回退执行的同名工具。
	shadowed := make(map[string]bool)
	for _, v := range adapters {
		shadowed[v.CapabilityId] = true
	}
	tools = slices.DeleteFunc(tools, func(v *v2.CapabilityVersion) bool { return shadowed[v.CapabilityId] })
	return append(tools, adapters...), nil
}

// ExecutionCapabilities 按目标全部登记先屏蔽同名工具，再按授权过滤适配器。
func (r *Resolver) ExecutionCapabilities(ctx context.Context, st *session.State, t *target.Target) ([]*v2.CapabilitySummary, error) {
	if st == nil || t == nil {
		return nil, service.ErrInvalid
	}
	regs, err := r.listAdapters(ctx, st.Created.GetBusinessLine(), t.ID, t.Version)
	if err != nil {
		return nil, err
	}
	if len(regs) == 0 {
		return runtime.ExecutionCapabilities(ctx, r.Catalog, st, t, r.CurrentScope)
	}
	registered := make(map[string]bool, len(regs))
	for _, reg := range regs {
		registered[reg.Spec.CapabilityId] = true
	}
	// 本次发现中两类能力使用同一份实时授权，避免重复查询祖先会话。
	scope, err := r.adapterScope(ctx, st)
	if err != nil {
		return nil, err
	}
	caps, err := runtime.ExecutionCapabilities(ctx, r.Catalog, st, t, func(context.Context, *session.State) (policy.CapabilityScope, error) {
		return scope, nil
	})
	if err != nil {
		return nil, err
	}
	caps = slices.DeleteFunc(caps, func(c *v2.CapabilitySummary) bool { return registered[c.CapabilityId] })
	type version struct{ id, version string }
	seen := make(map[version]bool)
	for _, reg := range regs {
		spec := reg.Spec
		key := version{spec.CapabilityId, spec.CapabilityVersion}
		if seen[key] || !reg.allowed(scope) {
			continue
		}
		seen[key] = true
		caps = append(caps, &v2.CapabilitySummary{
			CapabilityId: spec.CapabilityId, CapabilityVersion: spec.CapabilityVersion, RequiresPrepare: spec.RequiresPrepare,
			AllowedDataLabels: slices.Clone(spec.AllowedDataLabels), Description: reg.Description, ParamsSchemaJson: slices.Clone(reg.ParamsSchemaJSON),
		})
	}
	return caps, nil
}

// TightenEffectPolicy 只允许收紧基础策略。标识和期限的零值沿用目录声明。布尔零值一律收紧，受限目的端不得改为无限制。
func (r *Resolver) TightenEffectPolicy(base, override service.EffectPolicy) (service.EffectPolicy, error) {
	invalid := service.EffectPolicy{}
	changed := func(a, b string) bool { return b != "" && a != b }
	if changed(base.AdapterID, override.AdapterID) || changed(base.ReceiverID, override.ReceiverID) ||
		changed(base.DestinationBusinessLine, override.DestinationBusinessLine) || changed(base.Operation, override.Operation) ||
		changed(base.PolicyVersion, override.PolicyVersion) || override.ExitKind != 0 && override.ExitKind != base.ExitKind ||
		override.Preparer != nil || override.Prepared != nil ||
		override.AllowWithoutApproval && !base.AllowWithoutApproval || override.AllowUntrusted && !base.AllowUntrusted ||
		override.LocalDestination && !base.LocalDestination {
		return invalid, service.ErrInvalid
	}
	base.AllowWithoutApproval = override.AllowWithoutApproval
	base.AllowUntrusted = override.AllowUntrusted
	base.LocalDestination = override.LocalDestination
	if !override.ReconcileUntil.IsZero() {
		if !base.ReconcileUntil.IsZero() && override.ReconcileUntil.After(base.ReconcileUntil) {
			return invalid, service.ErrInvalid
		}
		base.ReconcileUntil = override.ReconcileUntil
	}
	if base.AllowedDestinations != nil && (override.AllowedDestinations == nil || !subsetOf(override.AllowedDestinations, base.AllowedDestinations)) {
		return invalid, service.ErrInvalid
	}
	base.AllowedDestinations = slices.Clone(override.AllowedDestinations)
	if s := override.Capability; s != nil {
		old := base.Capability
		if old == nil || s.IdempotencyWindowSeconds > old.IdempotencyWindowSeconds ||
			s.IdempotencyMode == v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY && s.IdempotencyWindowSeconds == 0 ||
			!subsetOf(s.AllowedDataLabels, old.AllowedDataLabels) {
			return invalid, service.ErrInvalid
		}
		// 只替换允许收窄的两项，其余字段（含未来新增字段）须完全相同。
		next := proto.CloneOf(old)
		next.IdempotencyWindowSeconds = s.IdempotencyWindowSeconds
		next.AllowedDataLabels = slices.Clone(s.AllowedDataLabels)
		if !proto.Equal(next, s) {
			return invalid, service.ErrInvalid
		}
		base.Capability = next
	}
	names := slices.Concat(base.RequiredParams, override.RequiredParams)
	base.RequiredParams = nil
	for _, name := range names {
		if slices.Contains(base.RequiredParams, name) {
			continue
		}
		if strings.TrimSpace(name) == "" || slices.ContainsFunc(base.RequiredParams, func(other string) bool { return strings.EqualFold(name, other) }) {
			return invalid, service.ErrInvalid
		}
		base.RequiredParams = append(base.RequiredParams, name)
	}
	base.BudgetCharges = maps.Clone(base.BudgetCharges)
	if len(override.BudgetCharges) > 0 && base.BudgetCharges == nil {
		base.BudgetCharges = make(map[string]int64, len(override.BudgetCharges))
	}
	for dim, n := range override.BudgetCharges {
		if dim == "" || n <= 0 {
			return invalid, service.ErrInvalid
		}
		base.BudgetCharges[dim] = max(base.BudgetCharges[dim], n)
	}
	return base, nil
}

func subsetOf(values, allowed []string) bool {
	for _, v := range values {
		if !slices.Contains(allowed, v) {
			return false
		}
	}
	return true
}

// WrapEffectPolicyResolver 有适配器时先解析受信基础策略，外部覆盖只能收紧。
func (r *Resolver) WrapEffectPolicyResolver(override service.EffectPolicyResolver, hasAdapters bool) service.EffectPolicyResolver {
	if override == nil {
		return r.ResolveEffect
	}
	if r.AdapterCatalog == nil && !hasAdapters {
		return override
	}
	return func(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
		base, err := r.ResolveEffect(ctx, st, intent)
		if err != nil {
			return service.EffectPolicy{}, err
		}
		extra, err := override(ctx, st, intent)
		if err != nil {
			return service.EffectPolicy{}, err
		}
		return r.TightenEffectPolicy(base, extra)
	}
}
