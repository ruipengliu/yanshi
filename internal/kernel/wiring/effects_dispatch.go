package wiring

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func (k *Kernel) DispatchPendingEffect(ctx context.Context, st *session.State, execID string) (bool, error) {
	if k == nil || k.Stores.Effects == nil || k.Service == nil || k.Store == nil || st == nil {
		return false, nil
	}
	exec := st.Executions.Get(execID)
	if exec == nil {
		return false, nil
	}
	sid := st.SessionID
	for _, effectID := range exec.PendingEffectIDs(st) {
		track := st.EffectStates.Get(effectID)
		if track.Dispatched {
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
			if a := track.Approval; a != nil && !k.now().Before(a.Deadline.AsTime()) {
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
		handled, err := k.dispatchReadyEffect(ctx, st, row)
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

func (k *Kernel) dispatchReadyEffect(ctx context.Context, st *session.State, row effect.Effect) (bool, error) {
	if row.ApprovalProofID != "" {
		if err := row.CheckApprovalLifetime(st.Created.GetBusinessLine(), k.Service.KernelKeys, k.now()); err != nil {
			return true, err
		}
	}
	sid, effID := row.SessionID, row.EffectID
	switch row.AdapterID {
	case effect.OutputAdapterID:
		return true, k.Service.DeliverOutputEffect(ctx, sid, effID)
	case effect.InteractionAdapterID:
		return true, k.Service.DispatchInteractionEffect(ctx, sid, effID)
	case effect.ScheduleAdapterID:
		return true, k.Service.DispatchScheduleEffect(ctx, sid, effID)
	case effect.CancelAdapterID:
		return true, k.Service.DispatchCancelEffect(ctx, sid, effID)
	case effect.ChildExecutionAdapterID:
		return true, k.dispatchChildExecutionEffect(ctx, st, row)
	case effect.NodeAdapterID, effect.SandboxAdapterID:
		return true, k.dispatchReceiverEffect(ctx, st, row)
	case effect.CapabilityAdapterID:
		return true, k.dispatchCatalogCapabilityEffect(ctx, st, row)
	default:
		if custom := k.opts.EffectAdapters[row.AdapterID]; custom != nil && k.Authority.AdapterCatalog != nil {
			cmd, err := service.ApprovalInputFromEffect(st, row)
			if err != nil {
				return true, err
			}
			return true, k.Service.DispatchEffect(ctx, sid, effID, service.EffectDispatchAdapter{
				ID:      row.AdapterID,
				Command: cmd,
				Dispatch: func(callCtx context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
					return k.dispatchCustomAdapter(callCtx, custom, sent)
				},
			}, service.ApprovalProofFromEffect(row))
		}
		return false, service.ErrExecutionConfiguration
	}
}

func (k *Kernel) dispatchCustomAdapter(callCtx context.Context, custom effect.AdapterClient, sent effect.Effect) (evidence *effect.Evidence, err error) {
	kind := "custom"
	if sent.AdapterID == effect.ThirdPartyA2AAdapterID {
		kind = "a2a"
	}
	defer func() { recordDispatch(kind, err) }()
	if k.Authority.AdapterCatalog == nil {
		return nil, service.ErrExecutionConfiguration
	}
	cc, ok := custom.(effect.ControlledAdapterClient)
	if !ok {
		if k.opts.Security.RequireControlledDispatch {
			return nil, service.ErrExecutionConfiguration
		}
		return custom.Dispatch(callCtx, sent)
	}
	d, err := k.Service.BuildControlledDispatch(callCtx, sent.Key, service.ControlledDispatchOptions{Audience: sent.AdapterID})
	if err != nil {
		return nil, err
	}
	if sent.DispatchEpoch < 0 || sent.DeliveryNo < 0 || d.Request.DispatchEpoch != uint64(sent.DispatchEpoch) || d.Request.DeliveryNo != uint64(sent.DeliveryNo) {
		return nil, effect.ErrTransition
	}
	return cc.DispatchControlled(callCtx, sent, d)
}

func (k *Kernel) dispatchChildExecutionEffect(ctx context.Context, st *session.State, row effect.Effect) error {
	if err := k.checkChildDelegationLimits(ctx, st, row.EffectID); err != nil {
		return err
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return err
	}
	var params struct {
		Target    string   `json:"target"`
		Task      string   `json:"task"`
		Context   string   `json:"context"`
		Artifacts []string `json:"artifacts"`
	}
	if len(row.ParamsJSON) > 0 {
		if err := json.Unmarshal([]byte(row.ParamsJSON), &params); err != nil {
			return fmt.Errorf("%w: invalid child_execution params", service.ErrInvalid)
		}
	}
	targetID := fallbackStr(params.Target, row.Recipient)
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
			inv := &v2.Invoke{
				SessionId:     st.SessionID,
				ExecId:        row.ExecID,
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

func (k *Kernel) dispatchCatalogCapabilityEffect(ctx context.Context, st *session.State, row effect.Effect) error {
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
			return k.invokeCatalog(callCtx, st, tool, sent.ExecID, sent)
		},
	}, service.ApprovalProofFromEffect(row))
}

// 兼容页的格式归 MCP 扩展。只有经过校验的纯页结果才能按说话人推导来源。
type attestedPageValidator interface {
	AttestedSegments(json.RawMessage) ([]*v2.AttestedSegment, error)
}

func (k *Kernel) invokeCatalog(callCtx context.Context, st *session.State, tool capability.Tool, execID string, sent effect.Effect) (evidence *effect.Evidence, err error) {
	inv := capability.Invocation{
		SessionID:    st.SessionID,
		RunID:        execID,
		CallID:       sent.EffectID,
		Arguments:    sent.ParamsJSON,
		BusinessLine: st.Created.GetBusinessLine(),
		EndUser:      st.Created.GetEndUser(),
		State:        st,
	}
	var res capability.Result
	var execErr error
	mcp := capname.IsMCP(tool.Spec.Name)
	ci, controlled := tool.Local.(capability.ControlledInvoker)
	security := k.opts.Security
	keys := security.KernelKeys
	enabled := mcp && keys != nil && keys.HasExecutionKeys()
	if mcp {
		defer func() { recordDispatch("mcp", err) }()
	}
	if enabled && controlled {
		d, err := k.Service.BuildControlledDispatch(callCtx, sent.Key, service.ControlledDispatchOptions{Audience: sent.AdapterID})
		if err != nil {
			return nil, err
		}
		if sent.DispatchEpoch < 0 || sent.DeliveryNo < 0 || d.Request.DispatchEpoch != uint64(sent.DispatchEpoch) || d.Request.DeliveryNo != uint64(sent.DeliveryNo) {
			return nil, effect.ErrTransition
		}
		res, execErr = ci.InvokeControlled(callCtx, d)
	} else {
		if mcp {
			// 有签发能力时缺失受控接口不能自动降级。生产只允许显式开启的只读兼容。
			legacy := !enabled
			if security.RequireControlledDispatch {
				legacy = security.LegacyReadOnlyDispatch
			}
			if !legacy || !tool.Spec.ReadOnly || sent.ApprovalProofID != "" || tool.RequiresApproval() {
				return nil, service.ErrExecutionConfiguration
			}
			metrics.RecordLegacyPath(metrics.LegacyControlledDispatch)
		}
		if ri, ok := tool.Local.(capability.ResultInvoker); ok {
			res, execErr = ri.InvokeResult(callCtx, inv)
		} else {
			res.Content, execErr = tool.Local.Invoke(callCtx, inv)
		}
	}
	if errors.Is(execErr, context.Canceled) || errors.Is(execErr, context.DeadlineExceeded) {
		return nil, execErr
	}
	if execErr != nil && mcp && !capability.IsToolError(execErr) && (!tool.Spec.ReadOnly || isControlledAuthError(execErr)) {
		return nil, execErr
	}
	untrusted := mcp
	var labels []string
	if !mcp && len(res.Page) != 0 {
		res, execErr = capability.Result{}, &capability.ToolError{Message: "非 MCP 能力禁止返回旁听页"}
	}
	if mcp && len(res.Page) != 0 {
		validator, ok := tool.Local.(attestedPageValidator)
		if !ok || execErr != nil || len(res.Content) != 0 {
			res, execErr = capability.Result{}, &capability.ToolError{Message: "旁听页来源或内容无效"}
		} else if segments, err := validator.AttestedSegments(res.Page); err != nil {
			res, execErr = capability.Result{}, &capability.ToolError{Message: "旁听页校验失败"}
		} else {
			untrusted = slices.ContainsFunc(segments, func(s *v2.AttestedSegment) bool {
				return s.GetRole() != v2.ParticipantRole_PARTICIPANT_ROLE_END_USER
			})
			if len(segments) != 0 {
				labels = []string{policy.NoThirdPartyA2A}
			}
		}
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
	ref, sha, mediaType, artErr := k.Service.StoreEffectResultArtifact(context.WithoutCancel(callCtx), sent.SessionID, sent.EffectID, sent.DeliveryNo, &v2.EffectResultBody{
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
		Untrusted:         untrusted,
		Labels:            labels,
	}, nil
}

func isControlledAuthError(err error) bool {
	return errors.Is(err, adapter.ErrExecutionDenied) || errors.Is(err, adapter.ErrInvalidToken) || errors.Is(err, adapter.ErrInvalidBinding) ||
		errors.Is(err, adapter.ErrReplayConflict) || errors.Is(err, adapter.ErrDispatchDeadline)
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
	if !ok || !authority.SupportsCatalogRetry(tool) {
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
		Tracer:  k.opts.Observability.Tracer,
		CheckBeforePoll: func(ctx context.Context, key effect.Key) error {
			if err := k.Service.CheckEffectBeforePoll(ctx, key); err != nil {
				return retryAuthorizationError(err)
			}
			return nil
		},
		AuthorizeDispatch: func(ctx context.Context, e effect.Effect) (effect.VerifiedApproval, error) {
			if e.AdapterID == effect.CapabilityAdapterID {
				if _, _, err := k.retryTool(ctx, e); err != nil {
					return effect.VerifiedApproval{}, err
				}
			} else if e.AdapterID == effect.NodeAdapterID || e.AdapterID == effect.SandboxAdapterID {
				if _, _, err := k.retryReceiver(ctx, e); err != nil {
					return effect.VerifiedApproval{}, err
				}
			} else if client := a.client(e.AdapterID); client == nil {
				return effect.VerifiedApproval{}, service.ErrExecutionConfiguration
			} else if _, controlled := client.(effect.ControlledAdapterClient); controlled {
				// 重投落盘会消耗投递序号，须先确认当前业务线可签发执行许可。
				st, err := k.Service.Load(ctx, e.SessionID)
				if err != nil {
					return effect.VerifiedApproval{}, err
				}
				keys := k.opts.Security.KernelKeys
				if keys == nil || !keys.CanSignExecutionProof(st.Created.GetBusinessLine()) {
					return effect.VerifiedApproval{}, service.ErrExecutionConfiguration
				}
			} else if k.opts.Security.RequireControlledDispatch {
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
			if exec := st.Executions.Get(row.ExecID); exec != nil {
				status.RunID = exec.ExecID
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
	if e.AdapterID == effect.NodeAdapterID || e.AdapterID == effect.SandboxAdapterID {
		st, tool, err := c.kernel.retryReceiver(ctx, e)
		if err != nil {
			return nil, err
		}
		err = c.kernel.sendControlled(ctx, st, e, tool)
		recordDispatch(e.AdapterID, err)
		return nil, err
	}
	if e.AdapterID == effect.CapabilityAdapterID {
		st, tool, err := c.kernel.retryTool(ctx, e)
		if err != nil {
			return nil, err
		}
		return c.kernel.invokeCatalog(ctx, st, tool, e.ExecID, e)
	}
	if cl := c.client(e.AdapterID); cl != nil {
		return c.kernel.dispatchCustomAdapter(ctx, cl, e)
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
		return fmt.Errorf("%w: %s", effect.ErrInvalid, err.Error())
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
	return errors.Is(err, policy.ErrDenied) || errors.Is(err, policy.ErrWithdrawn) || errors.Is(err, artifact.ErrNotFound)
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
