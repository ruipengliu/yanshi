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

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func (k *Kernel) DispatchPendingEffect(ctx context.Context, st *session.State, execID string) (*session.State, bool, error) {
	nextSt, handled, _, err := k.DispatchPendingEffectWithEvents(ctx, st, execID, nil)
	return nextSt, handled, err
}

// DispatchPendingEffectWithEvents 与 DispatchPendingEffect 相同，显式返回最新投影，并在内置输出直接提交时返回已提交事件，避免 Worker 二次读日志。
func (k *Kernel) DispatchPendingEffectWithEvents(ctx context.Context, st *session.State, execID string, fresh *service.CommittedProposal) (*session.State, bool, []*v1.Event, error) {
	if k == nil || k.Stores.Effects == nil || k.Service == nil || k.Store == nil || st == nil {
		return st, false, nil, nil
	}
	exec := st.Executions.Get(execID)
	if exec == nil {
		return st, false, nil, nil
	}
	sid := st.SessionID
	for _, effectID := range exec.PendingEffectIDs(st) {
		track := st.EffectStates.Get(effectID)
		if track.Dispatched {
			continue
		}
		row, cached := fresh.TakeReadyEffect(st, effectID)
		if !cached {
			var err error
			row, err = k.Stores.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: effectID})
			if errors.Is(err, effect.ErrNotFound) {
				continue
			}
			if err != nil {
				return st, false, nil, err
			}
		}
		if row.DispatchStage == effect.AwaitingApproval && st.Closed == nil {
			if a := track.Approval; a != nil && !k.now().Before(a.Deadline.AsTime()) {
				err := k.Service.ExpireEffectApproval(ctx, sid, effectID)
				if errors.Is(err, service.ErrConflict) {
					synced := st.Clone()
					return synced, true, nil, k.Store.Sync(ctx, synced)
				}
				return st, true, nil, err
			}
		}
		if row.DispatchStage != effect.Ready || row.OutcomeKnowledge != effect.Pending || row.CancelDisposition != effect.CancelNone {
			continue
		}
		beforeSeq := st.Seq
		nextSt, handled, events, err := k.dispatchReadyEffectWithEvents(ctx, st, row)
		if errors.Is(err, auth.ErrApprovalExpired) && row.ApprovalProofID != "" {
			handled, events, err = true, nil, k.Service.CancelExpiredApproval(ctx, row.Key)
		}
		if errors.Is(err, service.ErrConflict) {
			synced := st.Clone()
			if syncErr := k.Store.Sync(ctx, synced); syncErr != nil {
				return st, false, nil, syncErr
			}
			if synced.Seq > beforeSeq {
				return synced, true, nil, nil
			}
			return synced, false, nil, err
		}
		if err != nil {
			return nextSt, false, nil, err
		}
		if handled {
			return nextSt, true, events, nil
		}
	}
	return st, false, nil, nil
}

func (k *Kernel) dispatchReadyEffectWithEvents(ctx context.Context, st *session.State, row effect.Effect) (*session.State, bool, []*v1.Event, error) {
	if row.ApprovalProofID != "" {
		if err := effect.CheckApprovalLifetime(row, st.Created.GetBusinessLine(), k.Service.KernelKeys, k.now()); err != nil {
			return st, true, nil, err
		}
	}
	sid, effID := row.SessionID, row.EffectID
	switch row.AdapterID {
	case effect.OutputAdapterID:
		nextSt, events, err := k.Service.DeliverOutputWithState(ctx, st, row)
		return nextSt, true, events, err
	case effect.InteractionAdapterID:
		return st, true, nil, k.Service.DispatchInteractionEffect(ctx, sid, effID)
	case effect.ScheduleAdapterID:
		return st, true, nil, k.Service.DispatchScheduleEffect(ctx, sid, effID)
	case effect.CancelAdapterID:
		return st, true, nil, k.Service.DispatchCancelEffect(ctx, sid, effID)
	case effect.ChildExecutionAdapterID:
		nextSt, events, err := k.dispatchChildExecutionEffect(ctx, st, row)
		return nextSt, true, events, err
	default:
		return (compositeAdapter{kernel: k}).first(ctx, st, row)
	}
}

func (k *Kernel) dispatchCustomAdapter(callCtx context.Context, custom effect.AdapterClient, sent effect.Effect) (evidence *effect.Evidence, err error) {
	defer func() { recordDispatch("custom", err) }()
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

func (k *Kernel) dispatchChildExecutionEffect(ctx context.Context, st *session.State, row effect.Effect) (*session.State, []*v1.Event, error) {
	if err := k.checkChildDelegationLimits(ctx, st, row.EffectID); err != nil {
		return st, nil, err
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return st, nil, err
	}
	var params struct {
		Target    string   `json:"target"`
		Task      string   `json:"task"`
		Context   string   `json:"context"`
		Artifacts []string `json:"artifacts"`
	}
	if len(row.ParamsJSON) > 0 {
		if err := json.Unmarshal([]byte(row.ParamsJSON), &params); err != nil {
			return st, nil, fmt.Errorf("%w: invalid child_execution params", service.ErrInvalid)
		}
	}
	targetID := fallbackStr(params.Target, row.Recipient)
	task := fallbackStr(params.Task, row.Resource)
	argsBytes, err := json.Marshal(delegation.Args{Task: task, Context: params.Context, Artifacts: params.Artifacts})
	if err != nil {
		return st, nil, err
	}
	return k.Service.DispatchEffectWithState(ctx, st, row, service.EffectDispatchAdapter{
		ID:                 effect.ChildExecutionAdapterID,
		InitialReconcileAt: row.ReconcileUntil,
		Command:            cmd,
		Dispatch: func(callCtx context.Context, dispatchSt *session.State, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			if k.Delegator == nil || k.Delegator.Service == nil {
				return nil, service.ErrExecutionConfiguration
			}
			childID, err := delegation.ChildSessionID(dispatchSt.SessionID, sent.EffectID, dispatchSt.Created.GetEndUser())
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
			inv := &v1.DispatchInvoke{
				SessionId:  dispatchSt.SessionID,
				ExecId:     row.ExecID,
				CallId:     sent.EffectID,
				Capability: targetID,
				ParamsJson: argsBytes,
				Deadline:   timestamppb.New(sent.ReconcileUntil),
			}
			if err := k.Delegator.Dispatch(callCtx, delegation.NodeID(childID), inv); err != nil {
				return nil, err
			}
			return nil, nil
		},
	}, service.ApprovalProofFromEffect(row))
}

func (k *Kernel) dispatchCatalogCapabilityEffect(ctx context.Context, st *session.State, row effect.Effect) (*session.State, []*v1.Event, error) {
	tool, ok, err := k.findCatalogTool(ctx, st, row.CapabilityID, row.CapabilityVersion, row.Recipient)
	if err != nil {
		return st, nil, err
	}
	if !ok || tool.Local == nil {
		return st, nil, fmt.Errorf("%w: capability %q has no executable local/MCP provider", service.ErrInvalid, row.CapabilityID)
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return st, nil, err
	}
	return k.Service.DispatchEffectWithState(ctx, st, row, service.EffectDispatchAdapter{
		ID:      effect.CapabilityAdapterID,
		Command: cmd,
		Dispatch: func(callCtx context.Context, dispatchSt *session.State, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			return k.invokeCatalog(callCtx, dispatchSt, tool, sent.ExecID, sent)
		},
	}, service.ApprovalProofFromEffect(row))
}

func (k *Kernel) invokeCatalog(callCtx context.Context, st *session.State, tool capability.Tool, execID string, sent effect.Effect) (evidence *effect.Evidence, err error) {
	inv := capability.Invocation{
		SessionID:    st.SessionID,
		ExecID:       execID,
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
	outcome := effect.Succeeded
	isErr := false
	if execErr != nil {
		outcome = effect.FailedConfirmed
		isErr = true
		if len(res.Content) == 0 {
			res.Content = []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: execErr.Error()}}}}
		}
	}
	ref, sha, mediaType, artErr := k.Service.StoreEffectResultArtifact(context.WithoutCancel(callCtx), sent.SessionID, sent.EffectID, sent.DeliveryNo, &v1.EffectResultBody{
		Content: res.Content,
		IsError: isErr,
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
	a := compositeAdapter{kernel: k, fallback: adapter}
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
			if err := a.checkRetry(ctx, e); err != nil {
				return effect.VerifiedApproval{}, err
			}
			if err := k.Service.RecheckEffectRetry(ctx, e); err != nil {
				return effect.VerifiedApproval{}, retryAuthorizationError(err)
			}
			return k.Service.AuthorizeEffectDispatch(ctx, e)
		},
		StartRetry:     k.Service.StartEffectRetry,
		RecordEvidence: k.Service.RecordEffectEvidence,
		FinishUnknown:  k.Service.FinishUnknownEffect,
		SessionStatus:  k.Service.EffectSessionStatus,
		OnOutcome:      func(context.Context, effect.Effect, bool) {},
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
