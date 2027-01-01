package wiring

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

func (k *Kernel) dispatchReceiverEffect(ctx context.Context, st *session.State, row effect.Effect) (*session.State, []*v1.Event, error) {
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return st, nil, err
	}
	tool, ok, err := k.findCatalogTool(ctx, st, row.CapabilityID, row.CapabilityVersion, row.Recipient)
	if err != nil {
		return st, nil, err
	}
	if !ok {
		return st, nil, fmt.Errorf("%w: capability_unavailable %q", service.ErrInvalid, row.CapabilityID)
	}
	reconcileAt := row.ReconcileUntil
	if row.IdempotencyMode == v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY {
		// 使用服务端首次对账间隔，避免等到重投窗口已关闭才认领。
		reconcileAt = time.Time{}
	}
	return k.Service.DispatchEffectWithState(ctx, st, row, service.EffectDispatchAdapter{
		ID:                 row.AdapterID,
		InitialReconcileAt: reconcileAt,
		Command:            cmd,
		Dispatch: func(callCtx context.Context, dispatchSt *session.State, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			return nil, k.sendReceiver(callCtx, dispatchSt, sent, tool)
		},
	}, service.ApprovalProofFromEffect(row))
}

func recordDispatch(kind string, err error) {
	outcome := "dispatched"
	if err != nil {
		outcome = "error"
		if errors.Is(err, service.ErrExecutionConfiguration) || errors.Is(err, service.ErrInvalid) ||
			errors.Is(err, effect.ErrTransition) || errors.Is(err, effect.ErrInvalid) ||
			errors.Is(err, auth.ErrInvalidKernelToken) || isControlledAuthError(err) {
			outcome = "rejected"
		}
	}
	metrics.RecordControlledDispatch(kind, outcome)
}

func (k *Kernel) sendReceiver(ctx context.Context, st *session.State, sent effect.Effect, tool capability.Tool) (err error) {
	defer func() { recordDispatch(sent.AdapterID, err) }()
	user := st.Created.GetEndUser()
	if k.Hub == nil || sent.AdapterID != effect.NodeAdapterID {
		return service.ErrExecutionConfiguration
	}
	security := k.opts.Security
	keys := security.KernelKeys
	enabled := keys != nil && keys.HasExecutionKeys()
	if enabled && !keys.CanSignExecutionProof(st.Created.GetBusinessLine()) {
		return service.ErrExecutionConfiguration
	}
	info, err := k.Hub.Dir.Get(ctx, user, sent.Recipient)
	if err != nil {
		return err
	}
	if info.DispatchSelection != nil {
		if !enabled || info.DispatchSelection.GetVersion() != 1 {
			return service.ErrExecutionConfiguration
		}
		return k.sendControlled(ctx, st, sent, tool)
	}
	// 未启用执行密钥的非生产环境仅允许无审批的低风险调用直接派发。
	spec := info.Capability(tool.Capability)
	if enabled || security.RequireControlledDispatch || sent.ApprovalProofID != "" || tool.RequiresApproval() || spec.GetRisk() != v1.Risk_RISK_LOW {
		return fmt.Errorf("%w: controlled dispatch not negotiated", service.ErrExecutionConfiguration)
	}
	inv := &v1.DispatchInvoke{SessionId: st.SessionID, ExecId: sent.ExecID, CallId: service.NodeEffectCallID(st.SessionID, sent.EffectID),
		Capability: fallbackStr(tool.Capability, sent.CapabilityID), ParamsJson: []byte(sent.ParamsJSON), Deadline: timestamppb.New(sent.ReconcileUntil)}
	return k.Hub.Dispatch(ctx, user, sent.Recipient, inv)
}

// 重投只走受控分支，按当前目录和本次投递重新签发，不复用首投许可。
func (k *Kernel) retryReceiver(ctx context.Context, row effect.Effect) (*session.State, capability.Tool, error) {
	st, err := k.Service.Load(ctx, row.SessionID)
	if err != nil {
		return nil, capability.Tool{}, err
	}
	tool, ok, err := k.findCatalogTool(ctx, st, row.CapabilityID, row.CapabilityVersion, row.Recipient)
	if err != nil {
		return nil, capability.Tool{}, err
	}
	keys := k.opts.Security.KernelKeys
	if !ok || !tool.Spec.Idempotent || keys == nil || !keys.CanSignExecutionProof(st.Created.GetBusinessLine()) {
		return nil, capability.Tool{}, effect.ErrInvalid
	}
	return st, tool, nil
}

func (k *Kernel) sendControlled(ctx context.Context, st *session.State, sent effect.Effect, tool capability.Tool) error {
	if k.Hub == nil || sent.AdapterID != effect.NodeAdapterID {
		return service.ErrExecutionConfiguration
	}
	d, err := k.Service.BuildControlledDispatch(ctx, sent.Key, service.ControlledDispatchOptions{
		Operation: fallbackStr(tool.Capability, sent.CapabilityID), ReceiverID: sent.Recipient, Audience: sent.AdapterID,
	})
	if err != nil {
		return err
	}
	if sent.DispatchEpoch < 0 || sent.DeliveryNo < 0 || d.Request.DispatchEpoch != uint64(sent.DispatchEpoch) || d.Request.DeliveryNo != uint64(sent.DeliveryNo) {
		return effect.ErrTransition
	}
	call := &v1.DispatchInvoke{CallId: service.NodeEffectCallID(st.SessionID, sent.EffectID), Dispatch: d}
	return k.Hub.DispatchControlled(ctx, st.Created.GetEndUser(), sent.Recipient, call)
}
