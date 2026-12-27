package wiring

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/delegation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
)

// AuthorizeModelStep 校验 Ed25519 步令牌并复查外部披露边界（供 L2 gateway/modelapi 使用）。
func (k *Kernel) AuthorizeModelStep(ctx context.Context, token string) (*session.State, auth.StepTokenBinding, auth.KernelTokenLifetime, *target.Target, error) {
	st, binding, lifetime, err := k.Service.AuthorizeExecutionModel(ctx, token)
	if err != nil {
		return nil, auth.StepTokenBinding{}, auth.KernelTokenLifetime{}, nil, err
	}
	t, err := k.targets.Resolve(binding.BusinessLine, st.Target)
	if err != nil {
		return nil, auth.StepTokenBinding{}, auth.KernelTokenLifetime{}, nil, policy.ErrDenied
	}
	req := st.DisclosureRequest(policy.ExitExternalLoop, binding.BusinessLine+"/model-gateway")
	for _, fact := range st.History {
		req.ArtifactRefs = append(req.ArtifactRefs, session.EventArtifactRefs(fact)...)
	}
	if k.Service.Policy != nil {
		if d, err := k.Service.Policy.AuthorizeDisclosure(ctx, req); err != nil || d.Decision != policy.Allow {
			return nil, auth.StepTokenBinding{}, auth.KernelTokenLifetime{}, nil, policy.ErrDenied
		}
	}
	return st, binding, lifetime, t, nil
}

// ExecutionOptions 根据 Target 注册表构造 v2 决策上下文选项（仅传递硬安全上界与目标元信息）。
func (k *Kernel) ExecutionOptions(ctx context.Context, st *session.State) (service.DecideOptions, error) {
	t, err := k.targets.Resolve(st.Created.GetBusinessLine(), st.Target)
	if err != nil {
		return service.DecideOptions{}, err
	}
	opts := service.DecideOptions{
		AllowedModels: slices.Clone(t.AllowedModels),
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
func (k *Kernel) DecideRequest(ctx context.Context, st *session.State, execID string) (*v2.DecideRequest, error) {
	req, err := (kernelExecutionAdapter{kernel: k}).BuildDecideRequest(ctx, st, execID)
	if err != nil {
		return nil, err
	}
	if err := runtime.AuthorizeDecideRequest(ctx, st, req, k.Service.Policy, k.opts.Security.AcceptRelay); err != nil {
		return nil, err
	}
	return req, nil
}

type kernelExecutionAdapter struct {
	kernel *Kernel
}

func (a kernelExecutionAdapter) ExecutionRoot(ctx context.Context, st *session.State, id string) (string, *v2.ExecutionCallBudget, error) {
	budget := &v2.ExecutionCallBudget{Version: 1}
	if n, ok := a.kernel.opts.Limits.ManagedCallLimits[st.Created.BusinessLine]; ok {
		budget.Limit = &n
	}
	if t, err := a.kernel.targets.Resolve(st.Created.GetBusinessLine(), st.Target); err == nil && t.CallBudgetLimit != nil {
		lim := *t.CallBudgetLimit
		if budget.Limit == nil || lim < *budget.Limit {
			budget.Limit = &lim
		}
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

func (a kernelExecutionAdapter) BuildDecideRequest(ctx context.Context, st *session.State, execID string) (*v2.DecideRequest, error) {
	opts, err := a.kernel.ExecutionOptions(ctx, st)
	if err != nil {
		return nil, err
	}
	return a.kernel.Service.BuildDecideRequest(ctx, st, execID, opts)
}

func (a kernelExecutionAdapter) SubmitProposal(ctx context.Context, sid string, p *v2.Proposal) (*v2.SubmitProposalResponse, error) {
	return a.kernel.Service.SubmitProposal(ctx, sid, p, a.kernel.opts.ExecutionMandatory)
}

func (a kernelExecutionAdapter) SubmitProposalWithState(ctx context.Context, st *session.State, p *v2.Proposal) (*v2.SubmitProposalResponse, []*v2.Event, error) {
	return a.kernel.Service.SubmitProposalWithState(ctx, st, p, a.kernel.opts.ExecutionMandatory)
}

func (a kernelExecutionAdapter) DispatchPendingEffect(ctx context.Context, st *session.State, execID string) (bool, error) {
	return a.kernel.DispatchPendingEffect(ctx, st, execID)
}

func (a kernelExecutionAdapter) DispatchPendingEffectWithEvents(ctx context.Context, st *session.State, execID string) (bool, []*v2.Event, error) {
	return a.kernel.DispatchPendingEffectWithEvents(ctx, st, execID)
}

// WorkerConfig 返回纯 L0 v2 Execution Worker 配置。
func (k *Kernel) WorkerConfig(id string, pool workqueue.Pool, idle *workqueue.IdleGate) runtime.Config {
	cfg := runtime.Config{
		ID: id, Store: k.Store, Queue: k.Stores.Queue, Targets: k.opts.Targets,
		ModelGateway: k.ModelGateway, ExecutionLoops: k.targets, AcceptRelay: k.opts.Security.AcceptRelay,
		ExecutionService: kernelExecutionAdapter{kernel: k},
		RecoverCallTools: func(ctx context.Context, st *session.State) (bool, error) {
			if !st.HasCallToolRequests() {
				return false, nil
			}
			if k.Service.RecoverCallTools == nil {
				return false, service.ErrExecutionConfiguration
			}
			return k.Service.RecoverCallTools(ctx, st, "")
		},
		Policy: k.Service.Policy, CurrentCapabilityScope: k.Service.CurrentCapabilityScope,
		Catalog: k.Catalog, Delegation: k.Delegator,
		Live: k.opts.Observability.Live, LiveEndpoint: k.opts.Observability.LiveEndpoint,
		Logger: k.opts.Observability.Logger, Tracer: k.opts.Observability.Tracer,
		LeaseTTL: k.opts.Limits.LeaseTTL, Heartbeat: k.opts.Limits.LeaseTTL / 3, Idle: idle, Pool: pool,
		Meter: k.opts.Limits.Meter, Quotas: k.opts.Limits.Quotas,
		DrainTimeout: k.opts.Limits.DrainTimeout, Faults: k.opts.Observability.Injector,
		Schedules: k.Service,
	}
	if k.Notifier != nil {
		cfg.Notify = k.Notifier
	}
	return cfg
}
