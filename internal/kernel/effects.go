package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/capability"
	"yanshi/internal/capability/capname"
	"yanshi/internal/delegation"
	"yanshi/internal/effect"
	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/policy"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
)

const defaultCapabilityIdempotencyWindowSeconds uint32 = 300

// ResolveEffect 为纯 L0 内核提供全量效果策略路由器：覆盖 OUTPUT、CAPABILITY（本地/MCP/沙箱/Node/远端适配器）、
// INTERACTION、SCHEDULE、CHILD_EXECUTION 与 CANCEL 全部 6 类意图，并遵循 Fail-closed 安全门控。
func (k *Kernel) ResolveEffect(ctx context.Context, st *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
	if st == nil || st.Created == nil || intent == nil {
		return service.EffectPolicy{}, service.ErrInvalid
	}
	bl := st.Created.GetBusinessLine()
	now := k.now()
	switch intent.GetKind() {
	case v1.EffectKind_EFFECT_KIND_OUTPUT:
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
			Capability: &v1.AdapterCapabilitySpec{
				CapabilityId:         "output",
				CapabilityVersion:    "v1",
				CanonicalizerVersion: "jcs",
			},
		}, nil

	case v1.EffectKind_EFFECT_KIND_INTERACTION:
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
			Capability: &v1.AdapterCapabilitySpec{
				CapabilityId:         fallbackStr(intent.GetCapabilityId(), "interaction"),
				CapabilityVersion:    fallbackStr(intent.GetCapabilityVersion(), "v1"),
				CanonicalizerVersion: "jcs",
			},
		}, nil

	case v1.EffectKind_EFFECT_KIND_SCHEDULE:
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
			Capability: &v1.AdapterCapabilitySpec{
				CapabilityId:         fallbackStr(intent.GetCapabilityId(), "schedule"),
				CapabilityVersion:    fallbackStr(intent.GetCapabilityVersion(), "v1"),
				CanonicalizerVersion: "jcs",
			},
		}, nil

	case v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION:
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
			Capability: &v1.AdapterCapabilitySpec{
				CapabilityId:         fallbackStr(intent.GetCapabilityId(), "child_execution"),
				CapabilityVersion:    fallbackStr(intent.GetCapabilityVersion(), "v1"),
				CanonicalizerVersion: "jcs",
			},
		}, nil

	case v1.EffectKind_EFFECT_KIND_CANCEL:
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
			Capability: &v1.AdapterCapabilitySpec{
				CapabilityId:         fallbackStr(intent.GetCapabilityId(), "cancel"),
				CapabilityVersion:    fallbackStr(intent.GetCapabilityVersion(), "v1"),
				CanonicalizerVersion: "jcs",
			},
		}, nil

	case v1.EffectKind_EFFECT_KIND_CAPABILITY:
		return k.resolveCapabilityEffect(ctx, st, intent, now)

	default:
		return service.EffectPolicy{}, fmt.Errorf("%w: unsupported effect kind %s", service.ErrInvalid, intent.GetKind())
	}
}

func (k *Kernel) resolveCapabilityEffect(ctx context.Context, st *session.State, intent *v1.EffectIntent, now time.Time) (service.EffectPolicy, error) {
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
		if recipient == effect.ThirdPartyA2AAdapterID {
			exit = policy.ExitThirdPartyA2A
			allowWithoutApproval = false
		}
		return service.EffectPolicy{
			ExitKind:                exit,
			LocalDestination:        exit != policy.ExitThirdPartyA2A,
			DestinationBusinessLine: bl,
			AdapterID:               recipient,
			AllowWithoutApproval:    allowWithoutApproval,
			ReconcileUntil:          now.Add(time.Hour),
			Capability: &v1.AdapterCapabilitySpec{
				CapabilityId:         capID,
				CapabilityVersion:    capVer,
				CanonicalizerVersion: "jcs",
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
	spec := &v1.AdapterCapabilitySpec{
		CapabilityId:         capID,
		CapabilityVersion:    capVer,
		CanonicalizerVersion: "jcs",
	}
	if supportsCatalogRetry(tool) {
		spec.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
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
	fields, err := catalogApprovalFields(tool.Spec, intent.ParamsJson)
	if err != nil {
		return service.EffectPolicy{}, err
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
		AllowWithoutApproval:    !tool.RequiresApproval(),
		RequiredParams:          fields,
		AllowUntrusted:          !tool.RequiresApproval() && tool.Spec.ReadOnly,
		ReconcileUntil:          now.Add(ttl),
		Capability:              spec,
	}, nil
}

func catalogApprovalFields(spec capability.Spec, raw []byte) ([]string, error) {
	if len(spec.ApprovalParams) == 0 && len(spec.OptionalApprovalParams) == 0 {
		return nil, nil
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
	t, err := k.targets.resolve(st.Created.GetBusinessLine(), st.Agent)
	if err != nil {
		return capability.Tool{}, false, nil
	}
	var currentScope func(context.Context, *session.State) ([]*v1.CapabilityVersion, error)
	if k.Service != nil {
		currentScope = k.Service.CurrentCapabilityScope
	}
	tools, err := runtime.DispatchableExecutionTools(ctx, k.Catalog, k.targets, st, targetToDefinition(t), currentScope)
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
	t, err := k.targets.resolve(st.Created.GetBusinessLine(), st.Agent)
	if err != nil {
		return fmt.Errorf("%w: delegation_unavailable", service.ErrInvalid)
	}
	if depth := len(st.Created.GetParent().GetAncestors()) + 2; depth > t.Delegation.MaxDepth {
		return fmt.Errorf("%w: delegation_depth_exceeded (%d > %d)", service.ErrInvalid, depth, t.Delegation.MaxDepth)
	}
	open := 0
	for _, b := range st.Background {
		if delegation.IsNode(b.NodeID) {
			open++
		}
	}
	if k.Stores.Effects != nil {
		for effID, track := range st.EffectStates {
			if effID == excludeEffectID ||
				track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
				track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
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

func (k *Kernel) DispatchPendingEffect(ctx context.Context, st *session.State, execID, runID string, attempt uint32) (bool, error) {
	if k == nil || k.Stores.Effects == nil || k.Service == nil || k.Store == nil || st == nil {
		return false, nil
	}
	exec := st.Executions[execID]
	if exec == nil {
		return false, nil
	}
	sid := st.SessionID
	for _, effectID := range exec.PendingEffectIDs(st) {
		if st.DispatchedEffects[effectID] {
			continue
		}
		row, err := k.Stores.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: effectID})
		if errors.Is(err, effect.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		if row.DispatchStage == effect.AwaitingApproval && st.Closed == nil {
			if a := st.EffectStates[effectID].Approval; a != nil && !k.now().Before(a.Deadline.AsTime()) {
				err := k.Service.ExpireEffectApproval(ctx, sid, effectID)
				if errors.Is(err, service.ErrConflict) {
					return true, k.Store.Sync(ctx, st)
				}
				return true, err
			}
		}
		if row.DispatchStage != effect.Ready || row.OutcomeKnowledge != effect.Pending || row.CancelDisposition != effect.CancelNone {
			continue
		}
		beforeSeq := st.Seq
		handled, err := k.dispatchReadyEffect(ctx, st, row, runID, attempt)
		if errors.Is(err, auth.ErrApprovalExpired) && row.ApprovalProofID != "" {
			handled, err = true, k.Service.CancelExpiredApproval(ctx, row.Key)
		}
		if errors.Is(err, service.ErrConflict) {
			if syncErr := k.Store.Sync(ctx, st); syncErr != nil {
				return false, syncErr
			}
			if st.Seq > beforeSeq {
				return true, nil
			}
		}
		if err != nil {
			return false, err
		}
		if handled {
			return true, nil
		}
	}
	return false, nil
}

func (k *Kernel) dispatchReadyEffect(ctx context.Context, st *session.State, row effect.Effect, runID string, attempt uint32) (bool, error) {
	if row.ApprovalProofID != "" {
		if err := row.CheckApprovalLifetime(st.Created.GetBusinessLine(), k.Service.KernelKeys, k.now()); err != nil {
			return true, err
		}
	}
	sid, effID := row.SessionID, row.EffectID
	switch row.AdapterID {
	case effect.OutputAdapterID:
		return true, k.Service.DeliverOutputEffect(ctx, sid, effID, runID, attempt)
	case effect.InteractionAdapterID:
		return true, k.Service.DispatchInteractionEffect(ctx, sid, effID)
	case effect.ScheduleAdapterID:
		return true, k.Service.DispatchScheduleEffect(ctx, sid, effID)
	case effect.CancelAdapterID:
		return true, k.Service.DispatchCancelEffect(ctx, sid, effID)
	case effect.ChildExecutionAdapterID:
		return true, k.dispatchChildExecutionEffect(ctx, st, row, runID)
	case effect.NodeAdapterID:
		return true, k.dispatchNodeCapabilityEffect(ctx, st, row, runID)
	case effect.SandboxAdapterID:
		return true, k.dispatchSandboxCapabilityEffect(ctx, st, row, runID)
	case effect.CapabilityAdapterID:
		return true, k.dispatchCatalogCapabilityEffect(ctx, st, row, runID)
	default:
		if custom := k.opts.EffectAdapters[row.AdapterID]; custom != nil {
			cmd, err := service.ApprovalInputFromEffect(st, row)
			if err != nil {
				return true, err
			}
			return true, k.Service.DispatchEffect(ctx, sid, effID, service.EffectDispatchAdapter{
				ID:      row.AdapterID,
				Command: cmd,
				Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
					return custom.Dispatch(callCtx, sent)
				},
			}, service.ApprovalProofFromEffect(row))
		}
		return false, service.ErrExecutionConfiguration
	}
}

func (k *Kernel) dispatchChildExecutionEffect(ctx context.Context, st *session.State, row effect.Effect, runID string) error {
	if err := k.checkChildDelegationLimits(ctx, st, row.EffectID); err != nil {
		return err
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	var params struct {
		Target    string   `json:"target"`
		Agent     string   `json:"agent"`
		Task      string   `json:"task"`
		Context   string   `json:"context"`
		Artifacts []string `json:"artifacts"`
	}
	if len(row.ParamsJSON) > 0 {
		if err := json.Unmarshal([]byte(row.ParamsJSON), &params); err != nil {
			return fmt.Errorf("%w: invalid child_execution params", service.ErrInvalid)
		}
	}
	targetID := fallbackStr(params.Target, fallbackStr(params.Agent, row.Recipient))
	task := fallbackStr(params.Task, row.Resource)
	argsBytes, err := json.Marshal(delegation.Args{Task: task, Context: params.Context, Artifacts: params.Artifacts})
	if err != nil {
		return err
	}
	return k.Service.DispatchEffect(ctx, st.SessionID, row.EffectID, service.EffectDispatchAdapter{
		ID:                 effect.ChildExecutionAdapterID,
		InitialReconcileAt: row.ReconcileUntil,
		Command:            cmd,
		Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			if k.Delegator == nil || k.Delegator.Service == nil {
				return nil, service.ErrExecutionConfiguration
			}
			childID, err := delegation.ChildSessionID(st.SessionID, sent.EffectID, st.Created.GetEndUser())
			if err != nil {
				return &effect.Evidence{
					Key:               sent.Key,
					AdapterID:         sent.AdapterID,
					Recipient:         sent.Recipient,
					ParamsSHA256:      sent.ParamsSHA256,
					DispatchEpoch:     sent.DispatchEpoch,
					ReceiverReceiptID: "child:" + sent.EffectID,
					Outcome:           effect.FailedConfirmed,
				}, nil
			}
			inv := &v1.Invoke{
				SessionId:     st.SessionID,
				RunId:         runID,
				CallId:        sent.EffectID,
				Capability:    targetID,
				ArgumentsJson: string(argsBytes),
				Deadline:      timestamppb.New(sent.ReconcileUntil),
			}
			if err := k.Delegator.Dispatch(callCtx, delegation.NodeID(childID), inv); err != nil {
				return nil, err
			}
			return nil, nil
		},
	}, service.ApprovalProofFromEffect(row))
}

func (k *Kernel) dispatchNodeCapabilityEffect(ctx context.Context, st *session.State, row effect.Effect, runID string) error {
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	tool, ok, err := k.findCatalogTool(ctx, st, row.CapabilityID, row.CapabilityVersion, row.Recipient)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: capability_unavailable %q", service.ErrInvalid, row.CapabilityID)
	}
	capName := fallbackStr(tool.Capability, row.CapabilityID)
	return k.Service.DispatchEffect(ctx, st.SessionID, row.EffectID, service.EffectDispatchAdapter{
		ID:                 effect.NodeAdapterID,
		InitialReconcileAt: row.ReconcileUntil,
		Command:            cmd,
		Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			if k.Hub == nil {
				return nil, service.ErrExecutionConfiguration
			}
			inv := &v1.Invoke{
				SessionId:     st.SessionID,
				RunId:         runID,
				CallId:        service.NodeEffectCallID(st.SessionID, sent.EffectID),
				Capability:    capName,
				ArgumentsJson: row.ParamsJSON,
				Deadline:      timestamppb.New(sent.ReconcileUntil),
			}
			if err := k.Hub.Dispatch(callCtx, st.Created.GetEndUser(), sent.Recipient, inv); err != nil {
				return nil, err
			}
			return nil, nil
		},
	}, service.ApprovalProofFromEffect(row))
}

func (k *Kernel) dispatchSandboxCapabilityEffect(ctx context.Context, st *session.State, row effect.Effect, runID string) error {
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	tool, ok, err := k.findCatalogTool(ctx, st, row.CapabilityID, row.CapabilityVersion, row.Recipient)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: capability_unavailable %q", service.ErrInvalid, row.CapabilityID)
	}
	capName := fallbackStr(tool.Capability, row.CapabilityID)
	return k.Service.DispatchEffect(ctx, st.SessionID, row.EffectID, service.EffectDispatchAdapter{
		ID:                 effect.SandboxAdapterID,
		InitialReconcileAt: row.ReconcileUntil,
		Command:            cmd,
		Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			if k.Dispatch == nil {
				return nil, service.ErrExecutionConfiguration
			}
			inv := &v1.Invoke{
				SessionId:     st.SessionID,
				RunId:         runID,
				CallId:        service.NodeEffectCallID(st.SessionID, sent.EffectID),
				Capability:    capName,
				ArgumentsJson: row.ParamsJSON,
				Deadline:      timestamppb.New(sent.ReconcileUntil),
			}
			if err := k.Dispatch.Dispatch(callCtx, st.Created.GetEndUser(), sent.Recipient, inv, st.WorkClass()); err != nil {
				return nil, err
			}
			return nil, nil
		},
	}, service.ApprovalProofFromEffect(row))
}

func (k *Kernel) dispatchCatalogCapabilityEffect(ctx context.Context, st *session.State, row effect.Effect, runID string) error {
	tool, ok, err := k.findCatalogTool(ctx, st, row.CapabilityID, row.CapabilityVersion, row.Recipient)
	if err != nil {
		return err
	}
	if !ok || tool.Local == nil {
		return fmt.Errorf("%w: capability %q has no executable local/MCP provider", service.ErrInvalid, row.CapabilityID)
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	return k.Service.DispatchEffect(ctx, st.SessionID, row.EffectID, service.EffectDispatchAdapter{
		ID:      effect.CapabilityAdapterID,
		Command: cmd,
		Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			return k.invokeCatalog(callCtx, st, tool, runID, sent)
		},
	}, service.ApprovalProofFromEffect(row))
}

func (k *Kernel) invokeCatalog(callCtx context.Context, st *session.State, tool capability.Tool, runID string, sent effect.Effect) (*effect.Evidence, error) {
	inv := capability.Invocation{
		SessionID:    st.SessionID,
		RunID:        runID,
		CallID:       sent.EffectID,
		Arguments:    sent.ParamsJSON,
		BusinessLine: st.Created.GetBusinessLine(),
		EndUser:      st.Created.GetEndUser(),
		State:        st,
	}
	var res capability.Result
	var execErr error
	if ri, ok := tool.Local.(capability.ResultInvoker); ok {
		res, execErr = ri.InvokeResult(callCtx, inv)
	} else {
		res.Content, execErr = tool.Local.Invoke(callCtx, inv)
	}
	if errors.Is(execErr, context.Canceled) || errors.Is(execErr, context.DeadlineExceeded) {
		return nil, execErr
	}
	if execErr != nil && !tool.Spec.ReadOnly && !capability.IsToolError(execErr) && capname.IsMCP(tool.Spec.Name) {
		return nil, execErr
	}
	outcome := effect.Succeeded
	isErr := false
	if execErr != nil {
		outcome = effect.FailedConfirmed
		isErr = true
		if len(res.Content) == 0 {
			res.Content = model.TextBlocks(execErr.Error())
		}
	}
	ref, sha, mediaType, artErr := k.Service.StoreEffectResultArtifact(context.WithoutCancel(callCtx), sent.SessionID, sent.EffectID, sent.DeliveryNo, &v1.EffectResultBody{
		Content:  res.Content,
		IsError:  isErr,
		PageJson: res.Page,
	})
	if artErr != nil {
		return nil, artErr
	}
	return &effect.Evidence{
		Key:               sent.Key,
		AdapterID:         sent.AdapterID,
		Recipient:         sent.Recipient,
		ParamsSHA256:      sent.ParamsSHA256,
		DispatchEpoch:     sent.DispatchEpoch,
		ReceiverReceiptID: "cap:" + sent.EffectID,
		Outcome:           outcome,
		EvidenceRef:       ref,
		EvidenceSHA256:    sha,
		EvidenceMediaType: mediaType,
	}, nil
}

func supportsCatalogRetry(tool capability.Tool) bool {
	return tool.Local != nil && tool.NodeID == "" && tool.Spec.Idempotent && !capname.IsMCP(tool.Spec.Name)
}

func (k *Kernel) retryTool(ctx context.Context, e effect.Effect) (*session.State, capability.Tool, error) {
	st, err := k.Service.Load(ctx, e.SessionID)
	if err != nil {
		return nil, capability.Tool{}, err
	}
	tool, ok, err := k.findCatalogTool(ctx, st, e.CapabilityID, e.CapabilityVersion, e.Recipient)
	if err != nil {
		return nil, capability.Tool{}, err
	}
	if !ok || !supportsCatalogRetry(tool) {
		return nil, capability.Tool{}, service.ErrExecutionConfiguration
	}
	return st, tool, nil
}

// Reconciler 返回绑定到纯 L0 内核存储与适配器的效果账本对账器。
func (k *Kernel) Reconciler(adapter effect.AdapterClient) effect.Reconciler {
	a := compositeAdapter{kernel: k, adapters: k.opts.EffectAdapters, fallback: adapter}
	return effect.Reconciler{
		Clock:   k.Store.Clock,
		Effects: k.Stores.Effects,
		Adapter: a,
		Tracer:  k.opts.Tracer,
		AuthorizeDispatch: func(ctx context.Context, e effect.Effect) (effect.VerifiedApproval, error) {
			if e.AdapterID == effect.CapabilityAdapterID {
				if _, _, err := k.retryTool(ctx, e); err != nil {
					return effect.VerifiedApproval{}, err
				}
			} else if a.client(e.AdapterID) == nil {
				return effect.VerifiedApproval{}, service.ErrExecutionConfiguration
			}
			if err := k.Service.RecheckEffectRetry(ctx, e.Key); err != nil {
				return effect.VerifiedApproval{}, retryAuthorizationError(err)
			}
			return k.Service.AuthorizeEffectDispatch(ctx, e)
		},
		ReconcileBudgets: k.Service.ReconcileBudgets,
		RecordEvidence:   k.Service.RecordEffectEvidence,
		FinishUnknown:    k.Service.FinishUnknownEffect,
		SessionStatus: func(ctx context.Context, row effect.Effect) (effect.SessionStatus, error) {
			st, err := k.Store.Load(ctx, row.SessionID)
			if err != nil {
				return effect.SessionStatus{}, err
			}
			status := effect.SessionStatus{Open: st.Closed == nil}
			if exec := st.Executions[row.ExecID]; exec != nil {
				status.RunID = exec.SourceRunID
				status.BizVersion = exec.BizVersion
				status.ExecEpoch = exec.ExecEpoch
			}
			return status, nil
		},
		OnOutcome: func(context.Context, effect.Effect, bool) {},
	}
}

func (k *Kernel) RunReconciler(ctx context.Context, interval time.Duration, batch int) {
	if k == nil || k.Stores.Effects == nil {
		return
	}
	if interval <= 0 {
		interval = time.Second
	}
	if batch <= 0 {
		batch = 16
	}
	r := k.Reconciler(nil)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var sampled time.Time
	for {
		var workers sync.WaitGroup
		slots := min(4, batch)
		for i := range slots {
			limit := batch / slots
			if i < batch%slots {
				limit++
			}
			workers.Go(func() {
				if err := r.Step(ctx, limit); err != nil {
					metrics.ReconcileErrors.WithLabelValues("batch").Inc()
				}
			})
		}
		workers.Wait()
		now := k.now()
		if sampled.IsZero() || now.Sub(sampled) >= time.Minute {
			sampled = now
			sampleCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			stats, err := r.Effects.ReconcileStats(sampleCtx)
			cancel()
			if err != nil {
				metrics.ReconcileErrors.WithLabelValues("sample").Inc()
			} else {
				metrics.ReconcilePending.Set(float64(stats.Pending))
				metrics.ReconcileUnknown.Set(float64(stats.Unknown))
				age := 0.0
				if !stats.Oldest.IsZero() {
					age = max(0, now.Sub(stats.Oldest).Seconds())
				}
				metrics.ReconcileOldest.Set(age)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type compositeAdapter struct {
	kernel   *Kernel
	adapters map[string]effect.AdapterClient
	fallback effect.AdapterClient
}

func (c compositeAdapter) client(id string) effect.AdapterClient {
	if c.adapters != nil && c.adapters[id] != nil {
		return c.adapters[id]
	}
	return c.fallback
}

func (c compositeAdapter) Dispatch(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	if e.AdapterID == effect.CapabilityAdapterID {
		st, tool, err := c.kernel.retryTool(ctx, e)
		if err != nil {
			return nil, err
		}
		return c.kernel.invokeCatalog(ctx, st, tool, e.ExecID, e)
	}
	if cl := c.client(e.AdapterID); cl != nil {
		return cl.Dispatch(ctx, e)
	}
	return nil, service.ErrExecutionConfiguration
}

func (c compositeAdapter) Reconcile(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	if cl := c.client(e.AdapterID); cl != nil {
		return cl.Reconcile(ctx, e)
	}
	return nil, nil
}

func (c compositeAdapter) Cancel(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	if cl := c.client(e.AdapterID); cl != nil {
		return cl.Cancel(ctx, e)
	}
	return nil, nil
}

type budgetReconcileEffects struct {
	effect.Effects
	holdUnknown func(context.Context, effect.Key) error
}

func (x budgetReconcileEffects) FinishReconcile(ctx context.Context, key effect.Key, claim int64, next time.Time) (effect.Effect, error) {
	row, err := x.Effects.FinishReconcile(ctx, key, claim, next)
	if err != nil || row.OutcomeKnowledge != effect.Unknown {
		return row, err
	}
	err = x.holdUnknown(context.WithoutCancel(ctx), key)
	if errors.Is(err, service.ErrNotFound) || errors.Is(err, session.ErrGone) || errors.Is(err, usage.ErrBudgetDeleted) {
		err = errors.Join(effect.ErrDeleted, err)
	}
	return row, err
}

type disclosureEffects struct {
	effect.Effects
	checkRetry func(context.Context, effect.Key) error
}

func retryAuthorizationError(err error) error {
	if permanentDisclosureDenial(err) {
		return fmt.Errorf("%w: %s", effect.ErrInvalid, err)
	}
	return err
}

func permanentDisclosureDenial(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		return len(causes) > 0 && !slices.ContainsFunc(causes, func(cause error) bool { return !permanentDisclosureDenial(cause) })
	}
	if cause := errors.Unwrap(err); cause != nil {
		return permanentDisclosureDenial(cause)
	}
	return err == policy.ErrDenied || err == policy.ErrWithdrawn || err == artifact.ErrNotFound
}

func (x disclosureEffects) MarkDispatchStarted(ctx context.Context, key effect.Key, dispatch effect.Dispatch) (effect.Effect, error) {
	if dispatch.Claim > 0 {
		if err := x.checkRetry(ctx, key); err != nil {
			return effect.Effect{}, retryAuthorizationError(err)
		}
	}
	return x.Effects.MarkDispatchStarted(ctx, key, dispatch)
}

func fallbackStr(v, def string) string {
	if v != "" {
		return v
	}
	return def
}
