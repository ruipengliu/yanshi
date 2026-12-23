package wiring

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func (k *Kernel) resolveTrustedAdapterEffect(ctx context.Context, st *session.State, intent *v2.EffectIntent, now time.Time) (service.EffectPolicy, bool, error) {
	var zero service.EffectPolicy
	catalog := k.opts.AdapterCatalog
	if catalog == nil {
		return zero, false, nil
	}
	q := AdapterLookup{
		BusinessLine: st.Created.GetBusinessLine(), TargetID: st.Target.GetTargetId(), TargetVersion: st.Target.GetVersion(),
		CapabilityID: intent.CapabilityId, CapabilityVersion: intent.CapabilityVersion, Recipient: intent.Recipient, Resource: intent.Resource,
	}
	reg, err := catalog.Resolve(ctx, q)
	if errors.Is(err, ErrAdapterNotFound) {
		return zero, false, nil
	}
	if err == nil {
		err = ValidateAdapterRegistration(reg)
	}
	if err != nil {
		return zero, true, fmt.Errorf("%w: %v", service.ErrInvalid, err)
	}
	if !reg.matchesTarget(q.BusinessLine, q.TargetID, q.TargetVersion) || !reg.matchesDestination(q) ||
		reg.Spec.CapabilityId != q.CapabilityID || reg.Spec.CapabilityVersion != q.CapabilityVersion {
		return zero, true, service.ErrInvalid
	}
	scope, err := k.adapterScope(ctx, st)
	if err != nil {
		return zero, true, fmt.Errorf("%w: %v", service.ErrInvalid, err)
	}
	if !reg.allowed(scope) {
		return zero, true, service.ErrInvalid
	}
	var fields []string
	if len(reg.ApprovalParams)+len(reg.OptionalApprovalParams) > 0 {
		raw, err := k.effectParams(ctx, st, intent, reg.AdapterID)
		if err != nil {
			return zero, true, err
		}
		// 先拒绝重复键，避免 JSON 解码时后值覆盖前值。
		canonical, err := jcs.Canonicalize(raw)
		var args map[string]json.RawMessage
		if err != nil || json.Unmarshal(canonical, &args) != nil || args == nil {
			return zero, true, service.ErrInvalid
		}
		fields, err = declaredApprovalFields(reg.ApprovalParams, reg.OptionalApprovalParams, args)
		if err != nil {
			return zero, true, err
		}
		for _, name := range fields {
			if value, ok := args[name]; !ok || string(value) == "null" {
				return zero, true, service.ErrInvalid
			}
		}
	}
	exit := reg.ExitKind
	local := reg.AdapterID != effect.ThirdPartyA2AAdapterID
	if exit == 0 {
		exit = policy.ExitCapabilityAdapter
		if !local {
			exit = policy.ExitThirdPartyA2A
		}
	}
	if reg.LocalDestination != nil {
		local = *reg.LocalDestination
	}
	ttl := reg.ReconcileTTL
	if ttl == 0 {
		ttl = time.Hour
	}
	pol := service.EffectPolicy{
		AdapterID: reg.AdapterID, ReceiverID: reg.ReceiverID, Operation: fallbackStr(reg.Operation, reg.Spec.CapabilityId),
		PolicyVersion: reg.PolicyVersion, ExitKind: exit, LocalDestination: local, DestinationBusinessLine: q.BusinessLine,
		AllowWithoutApproval: reg.ApprovalMode != ApprovalModeAlways, AllowUntrusted: reg.ApprovalMode == ApprovalModeExempt,
		Capability: proto.CloneOf(reg.Spec), RequiredParams: fields, ReconcileUntil: now.Add(ttl),
	}
	if len(reg.AllowedDestinations) > 0 {
		pol.AllowedDestinations = slices.Clone(reg.AllowedDestinations)
	}
	return pol, true, nil
}

// 对账器复核时只传效果 ID，核对账本身份后再取原始参数。
func (k *Kernel) effectParams(ctx context.Context, st *session.State, intent *v2.EffectIntent, adapterID string) ([]byte, error) {
	if len(intent.ParamsJson) != 0 || !st.DispatchedEffects[intent.IntentId] {
		return intent.ParamsJson, nil
	}
	if k.Stores.Effects == nil {
		return nil, service.ErrExecutionConfiguration
	}
	key := effect.Key{SessionID: st.SessionID, EffectID: intent.IntentId}
	row, err := k.Stores.Effects.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if row.Key != key || row.AdapterID != adapterID || row.Recipient != intent.Recipient || row.CapabilityID != intent.CapabilityId ||
		row.CapabilityVersion != intent.CapabilityVersion || row.Resource != intent.Resource || row.DispatchStage != effect.DispatchStarted {
		return nil, service.ErrInvalid
	}
	return []byte(row.ParamsJSON), nil
}

// 转发许可只参与内置效果和普通工具的基础策略，不得扩展受信适配器目录或覆盖后续收紧。
func (k *Kernel) applyAcceptRelay(st *session.State, intent *v2.EffectIntent, rules service.EffectPolicy) service.EffectPolicy {
	accept := k.opts.Security.AcceptRelay
	if accept != nil && rules.AllowUntrusted && rules.Capability != nil &&
		!slices.Contains(rules.Capability.AllowedDataLabels, policy.UntrustedExternal) &&
		accept(st.Created.GetBusinessLine(), intent.Recipient) {
		rules.Capability = proto.CloneOf(rules.Capability)
		rules.Capability.AllowedDataLabels = append(rules.Capability.AllowedDataLabels, policy.UntrustedExternal)
	}
	return rules
}

func (k *Kernel) configureEffectPolicyResolver() {
	resolve := k.opts.ResolveEffect
	switch {
	case resolve == nil:
		k.Service.ResolveEffect = k.ResolveEffect
	case k.opts.AdapterCatalog == nil && k.opts.EffectAdapters == nil && len(k.opts.EffectAdapterFactories) == 0:
		k.Service.ResolveEffect = resolve
	default:
		k.Service.ResolveEffect = func(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
			base, err := k.ResolveEffect(ctx, st, intent)
			if err != nil {
				return service.EffectPolicy{}, err
			}
			override, err := resolve(ctx, st, intent)
			if err != nil {
				return service.EffectPolicy{}, err
			}
			return tightenEffectPolicy(base, override)
		}
	}
}

// 标识和期限的零值沿用目录声明。布尔零值一律收紧，受限目的端不得改为无限制。
func tightenEffectPolicy(base, override service.EffectPolicy) (service.EffectPolicy, error) {
	invalid := service.EffectPolicy{}
	changed := func(a, b string) bool { return b != "" && a != b }
	if changed(base.AdapterID, override.AdapterID) || changed(base.ReceiverID, override.ReceiverID) ||
		changed(base.DestinationBusinessLine, override.DestinationBusinessLine) || changed(base.Operation, override.Operation) ||
		changed(base.PolicyVersion, override.PolicyVersion) || override.ExitKind != 0 && override.ExitKind != base.ExitKind ||
		override.Prepared != nil && !proto.Equal(base.Prepared, override.Prepared) ||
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

// AdapterServices 只向扩展提供装配时所需的内核操作。
type AdapterServices struct {
	RecordEvidence func(context.Context, effect.Evidence) error
}

type EffectAdapterFactory func(AdapterServices) effect.AdapterClient

func (k *Kernel) initAdapterFactories() {
	clients := maps.Clone(k.opts.EffectAdapters)
	if clients == nil && len(k.opts.EffectAdapterFactories) > 0 {
		clients = make(map[string]effect.AdapterClient)
	}
	services := AdapterServices{RecordEvidence: k.Service.RecordEffectEvidence}
	for id, factory := range k.opts.EffectAdapterFactories {
		if factory != nil {
			clients[id] = factory(services)
		}
	}
	k.opts.EffectAdapters = clients
}
