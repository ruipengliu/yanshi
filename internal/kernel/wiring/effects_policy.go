package wiring

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

const defaultCapabilityIdempotencyWindowSeconds uint32 = 300

// ResolveEffect 为纯 L0 内核提供全量效果策略路由器：覆盖 OUTPUT、CAPABILITY（本地/MCP/沙箱/Node/远端适配器）、
// INTERACTION、SCHEDULE、CHILD_EXECUTION 与 CANCEL 全部 6 类意图，并遵循 Fail-closed 安全门控。
func (k *Kernel) ResolveEffect(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
	if st == nil || st.Created == nil || intent == nil {
		return service.EffectPolicy{}, service.ErrInvalid
	}
	bl := st.Created.GetBusinessLine()
	now := k.now()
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
				CapabilityId:         fallbackStr(intent.GetCapabilityId(), "interaction"),
				CapabilityVersion:    fallbackStr(intent.GetCapabilityVersion(), "v1"),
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
				CapabilityId:         fallbackStr(intent.GetCapabilityId(), "schedule"),
				CapabilityVersion:    fallbackStr(intent.GetCapabilityVersion(), "v1"),
				CanonicalizerVersion: "jcs",
				AllowedDataLabels:    []string{policy.UntrustedExternal},
			},
		}, nil

	case v2.EffectKind_EFFECT_KIND_CHILD_EXECUTION:
		if intent.GetRecipient() == "" || intent.GetResource() == "" {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		if err := k.checkChildDelegationLimits(ctx, st, ""); err != nil {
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
				CapabilityId:         fallbackStr(intent.GetCapabilityId(), "child_execution"),
				CapabilityVersion:    fallbackStr(intent.GetCapabilityVersion(), "v1"),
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
				CapabilityId:         fallbackStr(intent.GetCapabilityId(), "cancel"),
				CapabilityVersion:    fallbackStr(intent.GetCapabilityVersion(), "v1"),
				CanonicalizerVersion: "jcs",
				AllowedDataLabels:    []string{policy.UntrustedExternal},
			},
		}, nil

	case v2.EffectKind_EFFECT_KIND_CAPABILITY:
		return k.resolveCapabilityEffect(ctx, st, intent, now)

	default:
		return service.EffectPolicy{}, fmt.Errorf("%w: unsupported effect kind %s", service.ErrInvalid, intent.GetKind())
	}
}

func (k *Kernel) resolveCapabilityEffect(ctx context.Context, st *session.State, intent *v2.EffectIntent, now time.Time) (service.EffectPolicy, error) {
	capID := intent.GetCapabilityId()
	capVer := intent.GetCapabilityVersion()
	recipient := intent.GetRecipient()
	if capID == "" || capVer == "" || recipient == "" || intent.GetResource() == "" {
		return service.EffectPolicy{}, service.ErrInvalid
	}
	bl := st.Created.GetBusinessLine()
	if _, custom := k.opts.EffectAdapters[recipient]; custom || recipient == effect.ThirdPartyA2AAdapterID {
		exit := policy.ExitCapabilityAdapter
		allowWithoutApproval := true
		var allowedLabels []string
		if recipient == effect.ThirdPartyA2AAdapterID {
			exit = policy.ExitThirdPartyA2A
			allowWithoutApproval = false
		} else {
			allowedLabels = []string{policy.UntrustedExternal}
		}
		return service.EffectPolicy{
			ExitKind:                exit,
			LocalDestination:        exit != policy.ExitThirdPartyA2A,
			DestinationBusinessLine: bl,
			AdapterID:               recipient,
			AllowWithoutApproval:    allowWithoutApproval,
			ReconcileUntil:          now.Add(time.Hour),
			Capability: &v2.AdapterCapabilitySpec{
				CapabilityId:         capID,
				CapabilityVersion:    capVer,
				CanonicalizerVersion: "jcs",
				AllowedDataLabels:    allowedLabels,
			},
		}, nil
	}

	tool, ok, err := k.findCatalogTool(ctx, st, capID, capVer, recipient)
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
	if supportsCatalogRetry(tool) {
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
	// 对账器复核时只传已派发的效果 ID，动态能力仍按账本原参数核对审批字段。
	if tool.NodeID != "" && len(raw) == 0 && st.DispatchedEffects[intent.IntentId] {
		key := effect.Key{SessionID: st.SessionID, EffectID: intent.IntentId}
		row, err := k.Stores.Effects.Get(ctx, key)
		if err != nil {
			return service.EffectPolicy{}, err
		}
		if row.Key != key || row.AdapterID != adapterID || row.Recipient != recipient || row.CapabilityID != capID ||
			row.CapabilityVersion != capVer || row.Resource != intent.Resource || row.DispatchStage != effect.DispatchStarted {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		raw = []byte(row.ParamsJSON)
	}
	fields, err := catalogApprovalFields(tool.Spec, raw, dynamic)
	if err != nil {
		return service.EffectPolicy{}, err
	}
	taintGated := false
	if capname.IsMCP(tool.Spec.Name) {
		if s, ok := tool.Local.(capability.ApprovalSummarizer); ok && s.ApprovalSummary(capability.Invocation{}) != "" {
			taintGated = true
		}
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
		Operation:               fallbackStr(tool.Capability, capID),
		ReceiverID:              fallbackStr(tool.NodeID, recipient),
		AllowWithoutApproval:    !tool.RequiresApproval(),
		RequiredParams:          fields,
		AllowUntrusted:          !tool.RequiresApproval() && (tool.Spec.ReadOnly || !taintGated),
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
	fields := slices.Clone(spec.ApprovalParams)
	for _, name := range slices.Concat(spec.ApprovalParams, spec.OptionalApprovalParams) {
		for key := range args {
			if key != name && strings.EqualFold(key, name) {
				return nil, service.ErrInvalid
			}
		}
	}
	for _, name := range spec.OptionalApprovalParams {
		if _, ok := args[name]; ok {
			fields = append(fields, name)
		}
	}
	return fields, nil
}

func (k *Kernel) findCatalogTool(ctx context.Context, st *session.State, capID, capVer, recipient string) (capability.Tool, bool, error) {
	if k.Catalog == nil || k.opts.Targets == nil {
		return capability.Tool{}, false, nil
	}
	t, err := k.targets.resolve(st.Created.GetBusinessLine(), st.Target)
	if err != nil {
		return capability.Tool{}, false, nil
	}
	var currentScope func(context.Context, *session.State) (policy.CapabilityScope, error)
	if k.Service != nil {
		currentScope = k.Service.CurrentCapabilityScope
	}
	tools, err := runtime.DispatchableExecutionTools(ctx, k.Catalog, st, t, currentScope)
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

func (k *Kernel) checkChildDelegationLimits(ctx context.Context, st *session.State, excludeEffectID string) error {
	if st == nil {
		return fmt.Errorf("%w: delegation_unavailable", service.ErrInvalid)
	}
	t, err := k.targets.resolve(st.Created.GetBusinessLine(), st.Target)
	if err != nil {
		return fmt.Errorf("%w: delegation_unavailable", service.ErrInvalid)
	}
	if depth := len(st.Created.GetParent().GetAncestors()) + 2; depth > t.Delegation.MaxDepth {
		return fmt.Errorf("%w: delegation_depth_exceeded (%d > %d)", service.ErrInvalid, depth, t.Delegation.MaxDepth)
	}
	open := 0
	if k.Stores.Effects != nil {
		for effID, track := range st.EffectStates {
			if effID == excludeEffectID ||
				track.OutcomeKnowledge != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
				track.CancelDisposition != v2.CancelDisposition_CANCEL_DISPOSITION_NONE {
				continue
			}
			row, getErr := k.Stores.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: effID})
			if getErr == nil && row.AdapterID == effect.ChildExecutionAdapterID {
				open++
			}
		}
	}
	if open >= t.Delegation.MaxFanout {
		return fmt.Errorf("%w: delegation_fanout_exceeded (%d >= %d)", service.ErrInvalid, open, t.Delegation.MaxFanout)
	}
	return nil
}

func fallbackStr(v, def string) string {
	if v != "" {
		return v
	}
	return def
}
