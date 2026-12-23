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
)

// AuthorizeModelStep 校验 Ed25519 步令牌并复查外部披露边界（供 L2 gateway/modelapi 使用）。
func (k *Kernel) AuthorizeModelStep(ctx context.Context, token string) (*session.State, auth.StepTokenBinding, auth.KernelTokenLifetime, *target.Target, error) {
	st, binding, lifetime, err := k.Service.AuthorizeExecutionModel(ctx, token)
	if err != nil {
		return nil, auth.StepTokenBinding{}, auth.KernelTokenLifetime{}, nil, err
	}
	t, err := k.targets.resolve(binding.BusinessLine, st.Target)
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
	t, err := k.targets.resolve(st.Created.GetBusinessLine(), st.Target)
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
	opts.Capabilities, err = runtime.ExecutionCapabilities(ctx, k.Catalog, st, t, k.Service.CurrentCapabilityScope)
	if err != nil {
		return service.DecideOptions{}, err
	}
	regs, err := k.listAdapters(ctx, st.Created.GetBusinessLine(), t.ID, t.Version)
	if err != nil {
		return service.DecideOptions{}, err
	}
	if len(regs) > 0 {
		// 先按目标的全部登记屏蔽同名工具。授权收窄不能使被屏蔽的工具重新可见。
		registered := make(map[string]bool)
		for _, r := range regs {
			registered[r.Spec.CapabilityId] = true
		}
		opts.Capabilities = slices.DeleteFunc(opts.Capabilities, func(c *v2.CapabilitySummary) bool { return registered[c.CapabilityId] })
		allowed, err := k.dispatchableAdapterRegistrations(ctx, st, regs)
		if err != nil {
			return service.DecideOptions{}, err
		}
		type version struct{ id, version string }
		seen := make(map[version]bool)
		for _, r := range allowed {
			spec := r.Spec
			key := version{spec.CapabilityId, spec.CapabilityVersion}
			if seen[key] {
				continue
			}
			seen[key] = true
			opts.Capabilities = append(opts.Capabilities, &v2.CapabilitySummary{
				CapabilityId: spec.CapabilityId, CapabilityVersion: spec.CapabilityVersion, RequiresPrepare: spec.RequiresPrepare,
				AllowedDataLabels: slices.Clone(spec.AllowedDataLabels), Description: r.Description, ParamsSchemaJson: slices.Clone(r.ParamsSchemaJSON),
			})
		}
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
	if t, err := a.kernel.targets.resolve(st.Created.GetBusinessLine(), st.Target); err == nil && t.CallBudgetLimit != nil {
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
	if ex := p.Executions[parent.ExecId]; ex != nil {
		if !p.DispatchedEffects[parent.EffectId] || !slices.Contains(ex.EffectIDs, parent.EffectId) {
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

func (a kernelExecutionAdapter) DispatchPendingEffect(ctx context.Context, st *session.State, execID string) (bool, error) {
	return a.kernel.DispatchPendingEffect(ctx, st, execID)
}
