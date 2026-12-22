package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"sync"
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
)

const defaultCapabilityIdempotencyWindowSeconds uint32 = 300

// ResolveEffect 为 Core 提供生产全量效果策略路由器：覆盖 OUTPUT、CAPABILITY（本地/MCP/沙箱/Node/A2A/自定义适配器）、
// INTERACTION、SCHEDULE、CHILD_EXECUTION 与 CANCEL 全部 6 类意图，并遵循 Fail-closed 安全门控。
func (c *Core) ResolveEffect(ctx context.Context, st *session.State, intent *v1.EffectIntent) (service.EffectPolicy, error) {
	if st == nil || st.Created == nil || intent == nil {
		return service.EffectPolicy{}, service.ErrInvalid
	}
	bl := st.Created.GetBusinessLine()
	now := c.now()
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
		if err := c.checkChildDelegationLimits(ctx, st, ""); err != nil {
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
		target := intent.GetTargetEffectId()
		if target != "" && fromParams != "" && target != fromParams {
			return service.EffectPolicy{}, service.ErrInvalid
		}
		if target == "" {
			target = fromParams
		}
		if target == "" {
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
		return c.resolveCapabilityEffect(ctx, st, intent, now)

	default:
		return service.EffectPolicy{}, fmt.Errorf("%w: unsupported effect kind %s", service.ErrInvalid, intent.GetKind())
	}
}

func (c *Core) resolveCapabilityEffect(ctx context.Context, st *session.State, intent *v1.EffectIntent, now time.Time) (service.EffectPolicy, error) {
	capID := intent.GetCapabilityId()
	capVer := intent.GetCapabilityVersion()
	recipient := intent.GetRecipient()
	if capID == "" || capVer == "" || recipient == "" || intent.GetResource() == "" {
		return service.EffectPolicy{}, service.ErrInvalid
	}
	bl := st.Created.GetBusinessLine()
	if _, custom := c.opts.EffectAdapters[recipient]; custom || recipient == effect.ThirdPartyA2AAdapterID {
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

	tool, ok, err := c.findCatalogTool(ctx, st, capID, capVer, recipient)
	if err != nil {
		return service.EffectPolicy{}, err
	}
	if st.CreatedEnvelope.GetBizVersion() == runtime.EntryAUnifiedRead && recipient == effect.CapabilityAdapterID {
		def, err := c.opts.Agents.Get(st.Agent)
		if err != nil || !ok {
			return service.EffectPolicy{}, policy.ErrDenied
		}
		if def.Loop == nil {
			if intent.Resource != capID {
				return service.EffectPolicy{}, policy.ErrDenied
			}
			if err := runtime.CheckLocalRead(ctx, st, def.View(), tool, intent.IntentId, string(intent.ParamsJson), c.Service.Policy); err != nil {
				return service.EffectPolicy{}, err
			}
		}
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
	if (tool.NodeID == "" || tool.Local != nil) &&
		(capID == capname.MemorySaveCapability || capID == "schedule") {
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

// 仅扩充受信清单。结构体解码可能忽略大小写，拒绝会让实际命令与展示值分离的别名。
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

func (c *Core) findCatalogTool(ctx context.Context, st *session.State, capID, capVer, recipient string) (capability.Tool, bool, error) {
	if c.Catalog == nil || c.opts.Agents == nil {
		return capability.Tool{}, false, nil
	}
	def, err := c.opts.Agents.Get(st.Agent)
	if err != nil {
		return capability.Tool{}, false, nil
	}
	var currentScope func(context.Context, *session.State) ([]*v1.CapabilityVersion, error)
	if c.Service != nil {
		currentScope = c.Service.CurrentCapabilityScope
	}
	tools, err := runtime.DispatchableExecutionTools(ctx, c.Catalog, c.opts.Agents, st, def.View(), currentScope)
	if err != nil {
		return capability.Tool{}, false, err
	}
	for _, t := range tools {
		if capVer != "" && runtime.ToolVersion(t).GetCapabilityVersion() != capVer {
			continue
		}
		if t.NodeID != "" {
			if t.NodeID == recipient && (t.Spec.Name == capID || t.Capability == capID) {
				return t, true, nil
			}
			continue
		}
		if t.Spec.Name == capID && (t.Spec.ApprovalRecipient == "" || t.Spec.ApprovalRecipient == recipient) {
			return t, true, nil
		}
	}
	return capability.Tool{}, false, nil
}

func (c *Core) checkChildDelegationLimits(ctx context.Context, st *session.State, excludeEffectID string) error {
	if c.opts.Agents == nil || st == nil {
		return fmt.Errorf("%w: delegation_unavailable", service.ErrInvalid)
	}
	def, err := c.opts.Agents.Get(st.Agent)
	if err != nil || def == nil {
		return fmt.Errorf("%w: delegation_unavailable", service.ErrInvalid)
	}
	if depth := len(st.Created.GetParent().GetAncestors()) + 2; depth > def.Delegation.MaxDepth {
		return fmt.Errorf("%w: delegation_depth_exceeded (%d > %d)", service.ErrInvalid, depth, def.Delegation.MaxDepth)
	}
	open := 0
	for _, b := range st.Background {
		if delegation.IsNode(b.NodeID) {
			open++
		}
	}
	if c.Stores.Effects != nil {
		for effID, track := range st.EffectStates {
			if effID == excludeEffectID ||
				track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
				track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
				continue
			}
			row, getErr := c.Stores.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: effID})
			if getErr == nil && row.AdapterID == effect.ChildExecutionAdapterID {
				open++
			}
		}
	}
	if open >= def.Delegation.MaxFanout {
		return fmt.Errorf("%w: delegation_fanout_exceeded (%d >= %d)", service.ErrInvalid, open, def.Delegation.MaxFanout)
	}
	return nil
}

// DispatchPendingEffect 尝试派发当前 Execution 名下一个处于 ready 且尚未派发的内置/自定义效果。
// 返回 handled=true 表示本轮已推进或拦截一个效果，Worker 应同步状态并继续收敛；需要等待审批或已派发的效果返回 false。
func (c *Core) DispatchPendingEffect(ctx context.Context, st *session.State, execID, runID string, attempt uint32) (bool, error) {
	if c == nil || c.Stores.Effects == nil || c.Service == nil || c.Store == nil || st == nil {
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
		row, err := c.Stores.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: effectID})
		if errors.Is(err, effect.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		if row.DispatchStage == effect.AwaitingApproval && st.Closed == nil {
			if a := st.EffectStates[effectID].Approval; a != nil && !c.now().Before(a.Deadline.AsTime()) {
				err := c.Service.ExpireEffectApproval(ctx, sid, effectID)
				if errors.Is(err, service.ErrConflict) {
					return true, c.Store.Sync(ctx, st)
				}
				return true, err
			}
		}
		if row.DispatchStage != effect.Ready || row.OutcomeKnowledge != effect.Pending || row.CancelDisposition != effect.CancelNone {
			continue
		}
		beforeSeq := st.Seq
		handled, err := c.dispatchReadyEffect(ctx, st, row, runID, attempt)
		if errors.Is(err, auth.ErrApprovalExpired) && row.ApprovalProofID != "" {
			handled, err = true, c.Service.CancelExpiredApproval(ctx, row.Key)
		} else if errors.Is(err, policy.ErrDenied) && st.CreatedEnvelope.GetBizVersion() == runtime.EntryAUnifiedRead && row.AdapterID == effect.CapabilityAdapterID {
			handled, err = true, c.Service.RejectPendingRead(ctx, row, runID, attempt)
		}
		if errors.Is(err, service.ErrConflict) {
			if syncErr := c.Store.Sync(ctx, st); syncErr != nil {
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

func (c *Core) dispatchReadyEffect(ctx context.Context, st *session.State, row effect.Effect, runID string, attempt uint32) (bool, error) {
	// 到期恢复只依赖持久化命令和批准，不能被当前目录下线或撤权阻塞。真正派发时仍须再次核验。
	if row.ApprovalProofID != "" {
		if err := row.CheckApprovalLifetime(st.Created.GetBusinessLine(), c.Service.KernelKeys, c.now()); err != nil {
			return true, err
		}
	}
	sid, effID := row.SessionID, row.EffectID
	switch row.AdapterID {
	case effect.OutputAdapterID:
		return true, c.Service.DeliverOutputEffect(ctx, sid, effID, runID, attempt)
	case effect.InteractionAdapterID:
		return true, c.Service.DispatchInteractionEffect(ctx, sid, effID)
	case effect.ScheduleAdapterID:
		return true, c.Service.DispatchScheduleEffect(ctx, sid, effID)
	case effect.CancelAdapterID:
		return true, c.Service.DispatchCancelEffect(ctx, sid, effID)
	case effect.ChildExecutionAdapterID:
		return true, c.dispatchChildExecutionEffect(ctx, st, row, runID)
	case effect.NodeAdapterID:
		return true, c.dispatchNodeCapabilityEffect(ctx, st, row, runID)
	case effect.SandboxAdapterID:
		return true, c.dispatchSandboxCapabilityEffect(ctx, st, row, runID)
	case effect.CapabilityAdapterID:
		return true, c.dispatchCatalogCapabilityEffect(ctx, st, row, runID)
	default:
		if custom := c.opts.EffectAdapters[row.AdapterID]; custom != nil {
			cmd, err := service.ApprovalInputFromEffect(st, row)
			if err != nil {
				return true, err
			}
			return true, c.Service.DispatchEffect(ctx, sid, effID, service.EffectDispatchAdapter{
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

func (c *Core) dispatchChildExecutionEffect(ctx context.Context, st *session.State, row effect.Effect, runID string) error {
	if err := c.checkChildDelegationLimits(ctx, st, row.EffectID); err != nil {
		return err
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	var params struct {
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
	agentName := fallbackStr(params.Agent, row.Recipient)
	task := fallbackStr(params.Task, row.Resource)
	argsBytes, err := json.Marshal(delegation.Args{Task: task, Context: params.Context, Artifacts: params.Artifacts})
	if err != nil {
		return err
	}
	return c.Service.DispatchEffect(ctx, st.SessionID, row.EffectID, service.EffectDispatchAdapter{
		ID:                 effect.ChildExecutionAdapterID,
		InitialReconcileAt: row.ReconcileUntil,
		Command:            cmd,
		Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			if c.Delegator == nil || c.Delegator.Service == nil {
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
				Capability:    agentName,
				ArgumentsJson: string(argsBytes),
				Deadline:      timestamppb.New(sent.ReconcileUntil),
			}
			if err := c.Delegator.Dispatch(callCtx, delegation.NodeID(childID), inv); err != nil {
				return nil, err
			}
			return nil, nil
		},
	}, service.ApprovalProofFromEffect(row))
}

func (c *Core) dispatchNodeCapabilityEffect(ctx context.Context, st *session.State, row effect.Effect, runID string) error {
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	tool, ok, err := c.findCatalogTool(ctx, st, row.CapabilityID, row.CapabilityVersion, row.Recipient)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: capability_unavailable %q", service.ErrInvalid, row.CapabilityID)
	}
	capName := row.CapabilityID
	if tool.Capability != "" {
		capName = tool.Capability
	}
	return c.Service.DispatchEffect(ctx, st.SessionID, row.EffectID, service.EffectDispatchAdapter{
		ID:                 effect.NodeAdapterID,
		InitialReconcileAt: row.ReconcileUntil,
		Command:            cmd,
		Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			if c.Hub == nil {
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
			if err := c.Hub.Dispatch(callCtx, st.Created.GetEndUser(), sent.Recipient, inv); err != nil {
				return nil, err
			}
			return nil, nil
		},
	}, service.ApprovalProofFromEffect(row))
}

func (c *Core) dispatchSandboxCapabilityEffect(ctx context.Context, st *session.State, row effect.Effect, runID string) error {
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	tool, ok, err := c.findCatalogTool(ctx, st, row.CapabilityID, row.CapabilityVersion, row.Recipient)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: capability_unavailable %q", service.ErrInvalid, row.CapabilityID)
	}
	capName := row.CapabilityID
	if tool.Capability != "" {
		capName = tool.Capability
	}
	return c.Service.DispatchEffect(ctx, st.SessionID, row.EffectID, service.EffectDispatchAdapter{
		ID:                 effect.SandboxAdapterID,
		InitialReconcileAt: row.ReconcileUntil,
		Command:            cmd,
		Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			if c.Dispatch == nil {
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
			if err := c.Dispatch.Dispatch(callCtx, st.Created.GetEndUser(), sent.Recipient, inv, st.WorkClass()); err != nil {
				return nil, err
			}
			return nil, nil
		},
	}, service.ApprovalProofFromEffect(row))
}

func (c *Core) dispatchCatalogCapabilityEffect(ctx context.Context, st *session.State, row effect.Effect, runID string) error {
	tool, ok, err := c.findCatalogTool(ctx, st, row.CapabilityID, row.CapabilityVersion, row.Recipient)
	if err != nil {
		return err
	}
	if !ok || tool.Local == nil {
		if st.CreatedEnvelope.GetBizVersion() == runtime.EntryAUnifiedRead {
			return policy.ErrDenied
		}
		return fmt.Errorf("%w: capability %q has no executable local/MCP provider", service.ErrInvalid, row.CapabilityID)
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	return c.Service.DispatchEffect(ctx, st.SessionID, row.EffectID, service.EffectDispatchAdapter{
		ID:      effect.CapabilityAdapterID,
		Command: cmd,
		Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			return c.invokeCatalog(callCtx, st, tool, runID, sent)
		},
	}, service.ApprovalProofFromEffect(row))
}

func (c *Core) invokeCatalog(callCtx context.Context, st *session.State, tool capability.Tool, runID string, sent effect.Effect) (*effect.Evidence, error) {
	inv := capability.Invocation{
		SessionID:    st.SessionID,
		RunID:        runID,
		CallID:       sent.EffectID,
		Arguments:    sent.ParamsJSON,
		BusinessLine: st.Created.GetBusinessLine(),
		EndUser:      st.Created.GetEndUser(),
		State:        st,
	}
	if st.CreatedEnvelope.GetBizVersion() == runtime.EntryAUnifiedRead {
		def, err := c.opts.Agents.Get(st.Agent)
		if err != nil {
			return nil, policy.ErrDenied
		}
		inv.Agent = def.View()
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
		// 非只读 MCP 写入若仅因连接/超时/解码失败，结果是否已在远端生效未知，绝不能伪造 FailedConfirmed。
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
	ref, sha, mediaType, artErr := c.Service.StoreEffectResultArtifact(context.WithoutCancel(callCtx), sent.SessionID, sent.EffectID, sent.DeliveryNo, &v1.EffectResultBody{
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

// MCP 提示和设备声明没有承诺按 Effect ID 去重的窗口。
func supportsCatalogRetry(tool capability.Tool) bool {
	return tool.Local != nil && tool.NodeID == "" && tool.Spec.Idempotent && !capname.IsMCP(tool.Spec.Name)
}

func (c *Core) retryTool(ctx context.Context, e effect.Effect) (*session.State, capability.Tool, error) {
	st, err := c.Service.Load(ctx, e.SessionID)
	if err != nil {
		return nil, capability.Tool{}, err
	}
	tool, ok, err := c.findCatalogTool(ctx, st, e.CapabilityID, e.CapabilityVersion, e.Recipient)
	if err != nil {
		return nil, capability.Tool{}, err
	}
	if !ok || !supportsCatalogRetry(tool) {
		return nil, capability.Tool{}, service.ErrExecutionConfiguration
	}
	return st, tool, nil
}

// Reconciler 返回绑定到 Core 存储、适配器与会话状态的效果账本对账器。
func (c *Core) Reconciler(adapter effect.AdapterClient) effect.Reconciler {
	a := compositeEffectAdapter{core: c, adapters: c.opts.EffectAdapters, fallback: adapter}
	return effect.Reconciler{
		Clock:   c.Store.Clock,
		Effects: c.Stores.Effects,
		Adapter: a,
		Tracer:  c.opts.Tracer,
		AuthorizeDispatch: func(ctx context.Context, e effect.Effect) (effect.VerifiedApproval, error) {
			if e.AdapterID == effect.CapabilityAdapterID {
				if _, _, err := c.retryTool(ctx, e); err != nil {
					return effect.VerifiedApproval{}, err
				}
			} else if a.client(e.AdapterID) == nil {
				return effect.VerifiedApproval{}, service.ErrExecutionConfiguration
			}
			if err := c.Service.RecheckEffectRetry(ctx, e.Key); err != nil {
				return effect.VerifiedApproval{}, retryAuthorizationError(err)
			}
			return c.Service.AuthorizeEffectDispatch(ctx, e)
		},
		ReconcileBudgets: c.Service.ReconcileBudgets,
		RecordEvidence:   c.Service.RecordEffectEvidence,
		FinishUnknown:    c.Service.FinishUnknownEffect,
		SessionStatus: func(ctx context.Context, row effect.Effect) (effect.SessionStatus, error) {
			st, err := c.Store.Load(ctx, row.SessionID)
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

// RunReconciler 以固定间隔运行效果账本对账器，直到 ctx 取消。
func (c *Core) RunReconciler(ctx context.Context, interval time.Duration, batch int) {
	if c == nil || c.Stores.Effects == nil {
		return
	}
	if interval <= 0 {
		interval = time.Second
	}
	if batch <= 0 {
		batch = 16
	}
	r := c.Reconciler(nil)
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
		now := c.now()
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

type compositeEffectAdapter struct {
	core     *Core
	adapters map[string]effect.AdapterClient
	fallback effect.AdapterClient
}

func (a compositeEffectAdapter) client(id string) effect.AdapterClient {
	if c := a.adapters[id]; c != nil {
		return c
	}
	return a.fallback
}

// 认领和实际发送之间授权可能到期。已记派发的效果仍可按原标识查询。
func (a compositeEffectAdapter) recheckDispatch(ctx context.Context, e effect.Effect) error {
	if err := a.core.Service.RecheckEffectRetry(ctx, e.Key); err != nil {
		return err
	}
	_, err := a.core.Service.AuthorizeEffectDispatch(ctx, e)
	return err
}

func (a compositeEffectAdapter) Dispatch(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	if e.AdapterID == effect.CapabilityAdapterID {
		st, tool, err := a.core.retryTool(ctx, e)
		if err != nil {
			return nil, err
		}
		runID := e.ExecID
		if ex := st.Executions[e.ExecID]; ex != nil && ex.SourceRunID != "" {
			runID = ex.SourceRunID
		}
		if !a.core.now().Before(e.RetryDeadline()) {
			return nil, context.DeadlineExceeded
		}
		if err := a.recheckDispatch(ctx, e); err != nil {
			return nil, err
		}
		return a.core.invokeCatalog(ctx, st, tool, runID, e)
	}
	if c := a.client(e.AdapterID); c != nil {
		if err := a.recheckDispatch(ctx, e); err != nil {
			return nil, err
		}
		return c.Dispatch(ctx, e)
	}
	return nil, service.ErrExecutionConfiguration
}

func (a compositeEffectAdapter) Reconcile(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	if c := a.client(e.AdapterID); c != nil {
		return c.Reconcile(ctx, e)
	}
	return nil, service.ErrExecutionConfiguration
}

func (a compositeEffectAdapter) Cancel(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	if c := a.client(e.AdapterID); c != nil {
		return c.Cancel(ctx, e)
	}
	return nil, service.ErrExecutionConfiguration
}

func (c *Core) now() time.Time {
	if c != nil && c.Store != nil && c.Store.Clock != nil {
		return c.Store.Clock.Now()
	}
	return time.Now()
}

func fallbackStr(v, def string) string {
	if v != "" {
		return v
	}
	return def
}
