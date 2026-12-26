package authority

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func (r *Resolver) resolveTrustedAdapterEffect(ctx context.Context, st *session.State, intent *v2.EffectIntent, now time.Time) (service.EffectPolicy, bool, error) {
	var zero service.EffectPolicy
	catalog := r.AdapterCatalog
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
		return zero, true, fmt.Errorf("%w: %w", service.ErrInvalid, err)
	}
	if !reg.matchesTarget(q.BusinessLine, q.TargetID, q.TargetVersion) || !reg.matchesDestination(q) ||
		reg.Spec.CapabilityId != q.CapabilityID || reg.Spec.CapabilityVersion != q.CapabilityVersion {
		return zero, true, service.ErrInvalid
	}
	scope, err := r.adapterScope(ctx, st)
	if err != nil {
		return zero, true, fmt.Errorf("%w: %w", service.ErrInvalid, err)
	}
	if !reg.allowed(scope) {
		return zero, true, service.ErrInvalid
	}
	var fields []string
	if len(reg.ApprovalParams)+len(reg.OptionalApprovalParams) > 0 {
		raw, err := r.effectParams(ctx, st, intent, reg.AdapterID)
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
	var prepared *v2.PrepareResponse
	if reg.Spec.GetRequiresPrepare() {
		prepared, err = r.prepareEffect(ctx, st, intent, reg)
		if err != nil {
			return zero, true, err
		}
	}
	pol := service.EffectPolicy{
		AdapterID: reg.AdapterID, ReceiverID: reg.ReceiverID, Operation: cmp.Or(reg.Operation, reg.Spec.CapabilityId),
		PolicyVersion: reg.PolicyVersion, ExitKind: exit, LocalDestination: local, DestinationBusinessLine: q.BusinessLine,
		AllowWithoutApproval: reg.ApprovalMode != ApprovalModeAlways, AllowUntrusted: reg.ApprovalMode == ApprovalModeExempt,
		Capability: proto.CloneOf(reg.Spec), RequiredParams: fields, ReconcileUntil: now.Add(ttl), Prepared: prepared,
	}
	if len(reg.AllowedDestinations) > 0 {
		pol.AllowedDestinations = slices.Clone(reg.AllowedDestinations)
	}
	return pol, true, nil
}

func (r *Resolver) prepareEffect(ctx context.Context, st *session.State, intent *v2.EffectIntent, reg AdapterRegistration) (*v2.PrepareResponse, error) {
	if len(intent.ParamsJson) == 0 && st.EffectStates.Get(intent.IntentId).Dispatched {
		if r.Effects == nil {
			return nil, service.ErrExecutionConfiguration
		}
		key := effect.Key{SessionID: st.SessionID, EffectID: intent.IntentId}
		row, err := r.Effects.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		if row.Key != key || row.AdapterID != reg.AdapterID || row.Recipient != intent.Recipient || row.CapabilityID != intent.CapabilityId ||
			row.CapabilityVersion != intent.CapabilityVersion || row.Resource != intent.Resource || row.DispatchStage != effect.DispatchStarted {
			return nil, service.ErrInvalid
		}
		var proj *v2.SafetyProjection
		if row.SafetyProjectionProto != "" {
			proj = new(v2.SafetyProjection)
			if err := proto.Unmarshal([]byte(row.SafetyProjectionProto), proj); err != nil {
				return nil, fmt.Errorf("%w: invalid safety projection", service.ErrInvalid)
			}
		}
		return &v2.PrepareResponse{
			ImmutableCommand:   []byte(row.PreparedCommand),
			DisplayManifestJcs: []byte(row.DisplayManifestJCS),
			ResourceVersion:    row.ResourceVersion,
			SafetyProjection:   proj,
		}, nil
	}
	if reg.Preparer == nil {
		return nil, service.ErrExecutionConfiguration
	}
	resp, err := reg.Preparer(ctx, &v2.PrepareRequest{
		EffectId:          intent.GetIntentId(),
		CapabilityId:      reg.Spec.CapabilityId,
		CapabilityVersion: reg.Spec.CapabilityVersion,
		ParamsJson:        intent.GetParamsJson(),
		Recipient:         intent.GetRecipient(),
		Resource:          intent.GetResource(),
	})
	if err != nil || resp == nil || resp.GetRejectionCode() != "" {
		return nil, fmt.Errorf("%w: adapter prepare rejected", service.ErrInvalid)
	}
	return proto.CloneOf(resp), nil
}

// 对账器复核时只传效果 ID，核对账本身份后再取原始参数。
func (r *Resolver) effectParams(ctx context.Context, st *session.State, intent *v2.EffectIntent, adapterID string) ([]byte, error) {
	if len(intent.ParamsJson) != 0 || !st.EffectStates.Get(intent.IntentId).Dispatched {
		return intent.ParamsJson, nil
	}
	if r.Effects == nil {
		return nil, service.ErrExecutionConfiguration
	}
	key := effect.Key{SessionID: st.SessionID, EffectID: intent.IntentId}
	row, err := r.Effects.Get(ctx, key)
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
func (r *Resolver) applyAcceptRelay(st *session.State, intent *v2.EffectIntent, rules service.EffectPolicy) service.EffectPolicy {
	accept := r.AcceptRelay
	if accept != nil && rules.AllowUntrusted && rules.Capability != nil &&
		!slices.Contains(rules.Capability.AllowedDataLabels, policy.UntrustedExternal) &&
		accept(st.Created.GetBusinessLine(), intent.Recipient) {
		rules.Capability = proto.CloneOf(rules.Capability)
		rules.Capability.AllowedDataLabels = append(rules.Capability.AllowedDataLabels, policy.UntrustedExternal)
	}
	return rules
}

func (r *Resolver) resolveCatalogToolEffect(ctx context.Context, st *session.State, intent *v2.EffectIntent, now time.Time) (service.EffectPolicy, error) {
	capID := intent.GetCapabilityId()
	capVer := intent.GetCapabilityVersion()
	recipient := intent.GetRecipient()
	bl := st.Created.GetBusinessLine()
	tool, ok, err := r.FindCatalogTool(ctx, st, capID, capVer, recipient)
	if err != nil {
		return service.EffectPolicy{}, err
	}
	if !ok {
		return service.EffectPolicy{}, fmt.Errorf("%w: capability_unavailable %q", service.ErrInvalid, capID)
	}
	spec := &v2.AdapterCapabilitySpec{
		CapabilityId:         capID,
		CapabilityVersion:    capVer,
		CanonicalizerVersion: "jcs",
		AllowedDataLabels:    []string{policy.UntrustedExternal},
	}
	if SupportsCatalogRetry(tool) {
		spec.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		spec.IdempotencyWindowSeconds = defaultCapabilityIdempotencyWindowSeconds
	}
	exit := policy.ExitCapabilityAdapter
	if (tool.NodeID == "" || tool.Local != nil) && capID == "schedule" {
		exit = policy.ExitMemoryScheduleWrite
	}
	adapterID := effect.CapabilityAdapterID
	if tool.NodeID != "" {
		if capname.IsSandboxNode(tool.NodeID) {
			adapterID = effect.SandboxAdapterID
		} else {
			adapterID = effect.NodeAdapterID
		}
	}
	dynamic := tool.NodeID != "" || capname.IsMCP(tool.Spec.Name)
	raw := intent.ParamsJson
	if tool.NodeID != "" {
		raw, err = r.effectParams(ctx, st, intent, adapterID)
		if err != nil {
			return service.EffectPolicy{}, err
		}
	}
	fields, err := catalogApprovalFields(tool.Spec, raw, dynamic)
	if err != nil {
		return service.EffectPolicy{}, err
	}
	receiver, operation := cmp.Or(tool.NodeID, recipient), cmp.Or(tool.Capability, capID)
	if server, _, ok := capname.ParseMCPServer(tool.Spec.Name); ok {
		receiver, operation = capname.MCPReceiverID(server), capID
	}
	ttl := tool.Timeout
	if ttl <= 0 {
		ttl = time.Hour
	}
	return service.EffectPolicy{
		ExitKind:                exit,
		LocalDestination:        true,
		DestinationBusinessLine: bl,
		AdapterID:               adapterID,
		Operation:               operation,
		ReceiverID:              receiver,
		AllowWithoutApproval:    !tool.RequiresApproval(),
		RequiredParams:          fields,
		AllowUntrusted:          !tool.RequiresApproval() && (tool.Spec.ReadOnly || !tool.Spec.TaintGated),
		ReconcileUntil:          now.Add(ttl),
		Capability:              spec,
	}, nil
}

func catalogApprovalFields(spec capability.Spec, raw []byte, dynamic bool) ([]string, error) {
	if len(spec.ApprovalParams) == 0 && len(spec.OptionalApprovalParams) == 0 {
		if !dynamic {
			return nil, nil
		}
		var args map[string]json.RawMessage
		if json.Unmarshal(raw, &args) != nil || args == nil {
			return nil, service.ErrInvalid
		}
		if len(args) == 0 {
			return nil, nil
		}
		keys := make([]string, 0, len(args))
		for k := range args {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		return keys, nil
	}
	var args map[string]json.RawMessage
	if json.Unmarshal(raw, &args) != nil || args == nil {
		return nil, service.ErrInvalid
	}
	return declaredApprovalFields(spec.ApprovalParams, spec.OptionalApprovalParams, args)
}

func declaredApprovalFields(required, optional []string, args map[string]json.RawMessage) ([]string, error) {
	fields := slices.Clone(required)
	for _, name := range slices.Concat(required, optional) {
		for key := range args {
			if key != name && strings.EqualFold(key, name) {
				return nil, service.ErrInvalid
			}
		}
	}
	for _, name := range optional {
		if _, ok := args[name]; ok {
			fields = append(fields, name)
		}
	}
	return fields, nil
}

func (r *Resolver) listAdapters(ctx context.Context, bl, id, version string) ([]AdapterRegistration, error) {
	if r.AdapterCatalog == nil {
		return nil, nil
	}
	regs, err := r.AdapterCatalog.List(ctx, bl, id, version)
	if err != nil {
		return nil, err
	}
	for _, reg := range regs {
		if err := ValidateAdapterRegistration(reg); err != nil {
			return nil, fmt.Errorf("%w: %w", service.ErrInvalid, err)
		}
		if !reg.matchesTarget(bl, id, version) {
			return nil, service.ErrInvalid
		}
	}
	return regs, nil
}

func (r *Resolver) availableAdapterCapabilities(ctx context.Context, st *session.State) ([]*v2.CapabilityVersion, error) {
	regs, err := r.listAdapters(ctx, st.Created.GetBusinessLine(), st.Target.GetTargetId(), st.Target.GetVersion())
	if err != nil {
		return nil, err
	}
	var versions []*v2.CapabilityVersion
	for _, reg := range regs {
		versions = append(versions, reg.version())
	}
	return policy.IntersectCapabilityScope(versions, versions), nil
}

func (r *Resolver) adapterScope(ctx context.Context, st *session.State) (policy.CapabilityScope, error) {
	if r.CurrentScope == nil {
		return policy.CapabilityScope{}, service.ErrExecutionConfiguration
	}
	scope, err := r.CurrentScope(ctx, st)
	if err != nil {
		return policy.CapabilityScope{}, err
	}
	if t := st.SessionTaintContext(); t.RestrictCapabilities {
		if scope.Restricted {
			scope.Allowed = policy.IntersectCapabilityScope(scope.Allowed, t.CapabilityScope)
		} else {
			scope = policy.CapabilityScope{Restricted: true, Allowed: t.CapabilityScope}
		}
	}
	return scope, nil
}
