package wiring

import (
	"context"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 接收方和能力目录在首次派发、重试前检查与实际重投时必须选择同一条路径。
// 两次读取之间可能发生撤权或关闭，不能把预检结果缓存到实际发送阶段。
type adapterRoute struct {
	client effect.AdapterClient
	first  func(context.Context, *session.State, effect.Effect) (*session.State, []*v1.Event, error)
	reload func(context.Context, effect.Effect) (*session.State, capability.Tool, error)
	send   func(context.Context, *session.State, capability.Tool, effect.Effect) (*effect.Evidence, error)
}

type compositeAdapter struct {
	kernel   *Kernel
	fallback effect.AdapterClient
}

func (c compositeAdapter) route(id string) adapterRoute {
	k := c.kernel
	client := k.opts.EffectAdapters[id]
	if client == nil {
		client = c.fallback
	}
	r := adapterRoute{client: client}
	switch id {
	case effect.NodeAdapterID:
		r.first, r.reload, r.send = k.dispatchReceiverEffect, k.retryReceiver, k.resendReceiver
	case effect.CapabilityAdapterID:
		r.first, r.reload, r.send = k.dispatchCatalogCapabilityEffect, k.retryTool, k.resendTool
	}
	return r
}

func (k *Kernel) resendReceiver(ctx context.Context, st *session.State, tool capability.Tool, e effect.Effect) (*effect.Evidence, error) {
	err := k.sendControlled(ctx, st, e, tool)
	recordDispatch(e.AdapterID, err)
	return nil, err
}

func (k *Kernel) resendTool(ctx context.Context, st *session.State, tool capability.Tool, e effect.Effect) (*effect.Evidence, error) {
	return k.invokeCatalog(ctx, st, tool, e.ExecID, e)
}

func (c compositeAdapter) first(ctx context.Context, st *session.State, row effect.Effect) (*session.State, bool, []*v1.Event, error) {
	r := c.route(row.AdapterID)
	if r.first != nil {
		nextSt, events, err := r.first(ctx, st, row)
		return nextSt, true, events, err
	}
	k := c.kernel
	if r.client == nil || k.Authority.AdapterCatalog == nil {
		return st, false, nil, service.ErrExecutionConfiguration
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		return st, true, nil, err
	}
	nextSt, events, err := k.Service.DispatchEffectWithState(ctx, st, row, service.EffectDispatchAdapter{
		ID: row.AdapterID, Command: cmd,
		Dispatch: func(callCtx context.Context, _ *session.State, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			return k.dispatchCustomAdapter(callCtx, r.client, sent)
		},
	}, service.ApprovalProofFromEffect(row))
	return nextSt, true, events, err
}

func (c compositeAdapter) checkRetry(ctx context.Context, e effect.Effect) error {
	r := c.route(e.AdapterID)
	if r.reload != nil {
		_, _, err := r.reload(ctx, e)
		return err
	}
	k := c.kernel
	if r.client == nil {
		return service.ErrExecutionConfiguration
	}
	if _, controlled := r.client.(effect.ControlledAdapterClient); controlled {
		// 重投落盘会消耗投递序号，须先确认当前业务线可签发执行许可。
		st, err := k.Service.Load(ctx, e.SessionID)
		if err != nil {
			return err
		}
		keys := k.opts.Security.KernelKeys
		if keys == nil || !keys.CanSignExecutionProof(st.Created.GetBusinessLine()) {
			return service.ErrExecutionConfiguration
		}
	} else if k.opts.Security.RequireControlledDispatch {
		return service.ErrExecutionConfiguration
	}
	return nil
}

func (c compositeAdapter) Dispatch(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	r := c.route(e.AdapterID)
	var st *session.State
	var tool capability.Tool
	if r.reload != nil {
		var err error
		st, tool, err = r.reload(ctx, e)
		if err != nil {
			return nil, err
		}
	} else if r.client == nil || c.kernel.Authority.AdapterCatalog == nil {
		return nil, service.ErrExecutionConfiguration
	}
	// 预检和重投落盘后，目录查询、调度与状态读取都可能跨过撤权或超时。
	if err := c.kernel.Service.RecheckEffectRetry(ctx, e); err != nil {
		return nil, retryAuthorizationError(err)
	}
	if err := effect.CheckRetryHandoff(e, c.kernel.Store.Clock.Now()); err != nil {
		return nil, err
	}
	if r.send != nil {
		return r.send(ctx, st, tool, e)
	}
	return c.kernel.dispatchCustomAdapter(ctx, r.client, e)
}

func (c compositeAdapter) Reconcile(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	if cl := c.route(e.AdapterID).client; cl != nil {
		return cl.Reconcile(ctx, e)
	}
	return nil, nil
}

func (c compositeAdapter) Cancel(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	if cl := c.route(e.AdapterID).client; cl != nil {
		return cl.Cancel(ctx, e)
	}
	return nil, nil
}
