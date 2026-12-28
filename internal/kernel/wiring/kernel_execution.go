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
	return st, binding, lifetime, t, nil
}

// WatchModelStep 为受管模型流订阅权威与会话事件变更信号，避免逐 token 查库与解压完整会话快照。
// 若存在风控 Hook、记忆来源引用、未配置推送监听或监听断开，则立即失效并回退到逐帧完整复核。
func (k *Kernel) WatchModelStep(ctx context.Context, st *session.State) policy.AuthorityWatch {
	if k == nil || k.Service == nil || k.Service.Policy == nil || st == nil || st.Created == nil {
		return untrustedWatch()
	}
	eval := k.Service.Policy
	req := st.ExternalDisclosure(st.Created.GetBusinessLine() + "/" + service.ExecutionModelAudience)
	base := eval.WatchStream(ctx, req)
	if !base.Trusted {
		if base.Stop != nil {
			base.Stop()
		}
		return untrustedWatch()
	}
	evWatch := k.Stores.watchSessionEvents(ctx, st.SessionID, st.Seq)
	combined := combineWatches(base, evWatch)
	if !combined.Trusted {
		return untrustedWatch()
	}
	origPoll := combined.Poll
	combined.Poll = func() bool {
		if len(eval.Hooks) > 0 {
			return true
		}
		return origPoll != nil && origPoll()
	}
	return combined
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
	return (kernelExecutionAdapter{kernel: k}).BuildDecideRequest(ctx, st, execID, func(req *v2.DecideRequest) error {
		return runtime.AuthorizeDecideRequest(ctx, st, req, k.Service.Policy, k.opts.Security.AcceptRelay)
	})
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

func (a kernelExecutionAdapter) BuildDecideRequest(ctx context.Context, st *session.State, execID string, check func(*v2.DecideRequest) error) (*v2.DecideRequest, error) {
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

func (a kernelExecutionAdapter) SubmitProposalWithState(ctx context.Context, st *session.State, p *v2.Proposal) (*v2.SubmitProposalResponse, *service.CommittedProposal, error) {
	return a.kernel.Service.SubmitProposalWithState(ctx, st, p, a.kernel.opts.ExecutionMandatory)
}

func (a kernelExecutionAdapter) DispatchPendingEffectWithEvents(ctx context.Context, st *session.State, execID string, fresh *service.CommittedProposal) (bool, []*v2.Event, error) {
	return a.kernel.DispatchPendingEffectWithEvents(ctx, st, execID, fresh)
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
