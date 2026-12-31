package wiring

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
)

// AuthorizeExecutionStep 校验 Ed25519 步令牌并复查外部披露边界（供溢出快照工件读取使用）。
func (k *Kernel) AuthorizeExecutionStep(ctx context.Context, token string) (*session.State, auth.StepTokenBinding, auth.KernelTokenLifetime, *target.Target, error) {
	st, binding, lifetime, err := k.Service.AuthorizeExecutionStep(ctx, token)
	if err != nil {
		return nil, auth.StepTokenBinding{}, auth.KernelTokenLifetime{}, nil, err
	}
	t, err := k.targets.Resolve(binding.BusinessLine, st.Target)
	if err != nil {
		return nil, auth.StepTokenBinding{}, auth.KernelTokenLifetime{}, nil, policy.ErrDenied
	}
	return st, binding, lifetime, t, nil
}

// ExecutionOptions 根据 Target 注册表构造决策上下文选项（仅传递硬安全上界与目标元信息）。
func (k *Kernel) ExecutionOptions(ctx context.Context, st *session.State) (service.DecideOptions, error) {
	t, err := k.targets.Resolve(st.Created.GetBusinessLine(), st.Target)
	if err != nil {
		return service.DecideOptions{}, err
	}
	opts := service.DecideOptions{
		OptionalMeta: map[string]string{
			"target_id":      t.ID,
			"target_version": t.Version,
			"end_user":       st.Created.GetEndUser(),
		},
	}
	opts.Capabilities, err = k.Authority.ExecutionCapabilities(ctx, st, t)
	if err != nil {
		return service.DecideOptions{}, err
	}
	if targetFn := k.opts.ExecutionTarget; targetFn != nil {
		for _, capSpec := range opts.Capabilities {
			id := capSpec.GetCapabilityId()
			recipient, resource, err := targetFn(ctx, st, id)
			if err != nil {
				return service.DecideOptions{}, err
			}
			if (recipient == "") != (resource == "") {
				return service.DecideOptions{}, fmt.Errorf("%w: incomplete execution target for %q", service.ErrExecutionConfiguration, id)
			}
			if recipient != "" {
				opts.OptionalMeta["recipient."+id] = recipient
				opts.OptionalMeta["resource."+id] = resource
			}
		}
	}
	return opts, nil
}

// DecideRequest 为 HTTP 拉取方构造与 Worker 外发时相同的已授权视图。
func (k *Kernel) DecideRequest(ctx context.Context, st *session.State, execID string) (*v1.DecideRequest, error) {
	return (kernelExecutionAdapter{kernel: k}).BuildDecideRequest(ctx, st, execID, func(req *v1.DecideRequest) error {
		return runtime.AuthorizeDecideRequest(ctx, st, req, k.Service.Policy)
	})
}

type kernelExecutionAdapter struct {
	kernel *Kernel
}

func (a kernelExecutionAdapter) ExecutionRoot(ctx context.Context, st *session.State, id string) (string, *v1.ExecutionCallBudget, error) {
	budget := &v1.ExecutionCallBudget{Version: 1}
	if t, err := a.kernel.targets.Resolve(st.Created.GetBusinessLine(), st.Target); err == nil && t.CallBudgetLimit != nil {
		lim := *t.CallBudgetLimit
		budget.Limit = &lim
	}
	parent := st.Created.GetParent()
	if parent == nil {
		return id, budget, nil
	}
	p, err := a.kernel.Service.Load(ctx, parent.SessionId)
	if err != nil {
		return "", nil, err
	}
	expected, err := delegation.ChildSessionID(p.SessionID, parent.EffectId, p.Created.EndUser)
	if err != nil || expected != st.SessionID || p.Created.EndUser != st.Created.EndUser || p.Created.BusinessLine != st.Created.BusinessLine || p.Closed != nil {
		return "", nil, service.ErrConflict
	}
	if ex := p.Executions.Get(parent.ExecId); ex != nil {
		if !p.EffectStates.Get(parent.EffectId).Dispatched || !slices.Contains(ex.EffectIDs, parent.EffectId) {
			return "", nil, service.ErrConflict
		}
		return ex.RootExecID, proto.CloneOf(ex.CallBudget), nil
	}
	if budget.Limit != nil {
		return "", nil, service.ErrExecutionConfiguration
	}
	return id, budget, nil
}

func (a kernelExecutionAdapter) BuildDecideRequest(ctx context.Context, st *session.State, execID string, check func(*v1.DecideRequest) error) (*v1.DecideRequest, error) {
	opts, err := a.kernel.ExecutionOptions(ctx, st)
	if err != nil {
		return nil, err
	}
	if check == nil {
		return nil, policy.ErrDenied
	}
	opts.CheckDisclosure = check
	return a.kernel.Service.BuildDecideRequest(ctx, st, execID, opts)
}

func (a kernelExecutionAdapter) SubmitProposalWithState(ctx context.Context, st *session.State, p *v1.Proposal) (*v1.SubmitProposalResponse, *service.CommittedProposal, error) {
	return a.kernel.Service.SubmitProposalWithState(ctx, st, p, a.kernel.opts.ExecutionMandatory)
}

func (a kernelExecutionAdapter) DispatchPendingEffectWithEvents(ctx context.Context, st *session.State, execID string, fresh *service.CommittedProposal) (bool, []*v1.Event, error) {
	return a.kernel.DispatchPendingEffectWithEvents(ctx, st, execID, fresh)
}

// WorkerConfig 返回纯 L0 Execution Worker 配置。
func (k *Kernel) WorkerConfig(id string, pool workqueue.Pool, idle *workqueue.IdleGate) runtime.Config {
	return runtime.Config{
		ID: id, Store: k.Store, Queue: k.Stores.Queue, Targets: k.opts.Targets,
		ExecutionLoops:         k.targets,
		ExecutionService:       kernelExecutionAdapter{kernel: k},
		Policy:                 k.Service.Policy,
		CurrentCapabilityScope: k.Service.CurrentCapabilityScope,
		Catalog:                k.Catalog, Delegation: k.Delegator,
		Live:   k.opts.Observability.Live,
		Logger: k.opts.Observability.Logger, Tracer: k.opts.Observability.Tracer,
		LeaseTTL: k.opts.Limits.LeaseTTL, Heartbeat: k.opts.Limits.LeaseTTL / 3, Idle: idle, Pool: pool,
		DrainTimeout: k.opts.Limits.DrainTimeout,
		Schedules:    k.Service,
	}
}
