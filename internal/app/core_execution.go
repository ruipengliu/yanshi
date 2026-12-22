package app

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/decider"
	"yanshi/internal/delegation"
	"yanshi/internal/effect"
	"yanshi/internal/extloop"
	"yanshi/internal/policy"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
)

func (c *Core) initExternalLoops() {
	opts := &c.opts
	reg, _ := opts.Loops.(*extloop.Registry)
	if opts.ExecutionLoops != nil {
		c.ExecutionLoops = opts.ExecutionLoops
	} else if reg != nil {
		c.ExecutionLoops = newV2LoopRegistry(reg, opts.Logger)
	}
	if reg != nil || opts.KernelKeys != nil {
		c.LoopModels = &extloop.Endpoint{Agents: opts.Agents, Gateway: c.ModelGateway, IDs: opts.IDs("use"), Logger: opts.Logger, Tracer: opts.Tracer}
		if reg != nil {
			c.LoopModels.Keys = reg.Keys
		}
		if opts.KernelKeys != nil {
			c.LoopModels.AuthorizeExecution = c.executionModelGrant
		}
		c.LoopModels.Access = opts.DefinitionAccess
	}
}

// ExecutionOptions 提供远端决策所需的 Agent 版本和已授权的能力摘要。
func (c *Core) ExecutionOptions(ctx context.Context, st *session.State) (service.DecideOptions, error) {
	def, err := c.opts.Agents.Get(st.Agent)
	if err != nil {
		return service.DecideOptions{}, err
	}
	opts := service.DecideOptions{OptionalMeta: map[string]string{
		"agent_name": def.Name, "agent_version": def.Version, "system": def.Instructions,
		"end_user": st.Created.GetEndUser(),
	}}
	opts.AllowedModels = ExecutionModels(def)
	if def.Loop != nil {
		opts.OptionalMeta["entry"] = "bridge"
	}
	opts.Capabilities, err = runtime.ExecutionCapabilities(ctx, c.Catalog, c.opts.Agents, st, def.View(), c.Service.CurrentCapabilityScope)
	if err != nil {
		return service.DecideOptions{}, err
	}
	if target := c.opts.ExecutionTarget; target != nil {
		for _, cap := range opts.Capabilities {
			id := cap.GetCapabilityId()
			recipient, resource, err := target(ctx, st, id)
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

// ExecutionModels 与实际模型网关校验使用同一份 AgentDef。
func ExecutionModels(def *agentdef.Def) []string {
	if def.Loop != nil {
		return slices.Clone(def.Loop.Models)
	}
	out := []string{def.Model}
	if summary := def.Context.SummaryModel; summary != "" && summary != def.Model {
		out = append(out, summary)
	}
	return out
}

func (c *Core) executionModelGrant(ctx context.Context, token string) (extloop.ExecutionModelGrant, error) {
	st, binding, lifetime, err := c.Service.AuthorizeExecutionModel(ctx, token)
	if err != nil {
		return extloop.ExecutionModelGrant{}, err
	}
	def, err := c.opts.Agents.Get(st.Agent)
	if err != nil || (c.opts.DefinitionAccess != nil && !c.opts.DefinitionAccess.AllowsAgent(binding.BusinessLine, st.Agent.GetName())) {
		return extloop.ExecutionModelGrant{}, policy.ErrDenied
	}
	req := st.DisclosureRequest(policy.ExitExternalLoop, binding.BusinessLine+"/model-gateway")
	for _, fact := range st.History {
		req.ArtifactRefs = append(req.ArtifactRefs, session.EventArtifactRefs(fact)...)
	}
	if c.Service.Policy != nil {
		if decision, err := c.Service.Policy.AuthorizeDisclosure(ctx, req); err != nil || decision.Decision != policy.Allow {
			return extloop.ExecutionModelGrant{}, policy.ErrDenied
		}
	}
	return extloop.ExecutionModelGrant{SessionID: binding.SessionID, ExecID: binding.ExecID, ExecEpoch: binding.ExecEpoch,
		RunID:        st.Executions[binding.ExecID].SourceRunID,
		BusinessLine: binding.BusinessLine, EndUser: binding.EndUser, Agent: st.Agent, ExpiresAt: lifetime.ExpiresAt,
		AllowedModels: ExecutionModels(def), AllowedSpeech: []string{c.ModelGateway.ASRModel, c.ModelGateway.TTSModel}}, nil
}

type executionServiceAdapter struct {
	core *Core
}

// ExecutionRoot 只读平台创建的父引用和父分片权威投影。读取失败时禁止给子任务另发额度。
func (a executionServiceAdapter) ExecutionRoot(ctx context.Context, st *session.State, id string) (string, *v1.ExecutionCallBudget, error) {
	budget := &v1.ExecutionCallBudget{Version: 1}
	if n, ok := a.core.opts.ManagedCallLimits[st.Created.BusinessLine]; ok {
		budget.Limit = &n
	}
	parent := st.Created.GetParent()
	if parent == nil {
		return id, budget, nil
	}
	p, err := a.core.Service.Load(ctx, parent.SessionId)
	if err != nil {
		return "", nil, err
	}
	expected, err := delegation.ChildSessionID(p.SessionID, parent.CallId, p.Created.EndUser)
	if err != nil || expected != st.SessionID || p.Created.EndUser != st.Created.EndUser || p.Created.BusinessLine != st.Created.BusinessLine || p.Closed != nil {
		return "", nil, service.ErrConflict
	}
	if ex := p.Executions[parent.RunId]; ex != nil {
		if !p.DispatchedEffects[parent.CallId] || !slices.Contains(ex.EffectIDs, parent.CallId) {
			return "", nil, service.ErrConflict
		}
		return ex.RootExecID, proto.CloneOf(ex.CallBudget), nil
	}
	if budget.Limit != nil {
		return "", nil, service.ErrExecutionConfiguration
	}
	return id, budget, nil
}

func (a executionServiceAdapter) BuildDecideRequest(ctx context.Context, st *session.State, execID string) (*v1.DecideRequest, error) {
	opts, err := a.core.ExecutionOptions(ctx, st)
	if err != nil {
		return nil, err
	}
	if st.CreatedEnvelope.GetBizVersion() == runtime.EntryAUnifiedRead && opts.OptionalMeta["entry"] != "bridge" {
		for _, cap := range opts.Capabilities {
			id := cap.GetCapabilityId()
			// 本机目录有独立的受信目标，不能从模型参数或远端适配器登记推导。
			if _, reserved := a.core.opts.EffectAdapters[effect.CapabilityAdapterID]; reserved {
				return nil, service.ErrExecutionConfiguration
			}
			opts.OptionalMeta["recipient."+id] = effect.CapabilityAdapterID
			opts.OptionalMeta["resource."+id] = id
		}
	}
	return a.core.Service.BuildDecideRequest(ctx, st, execID, opts)
}

func (a executionServiceAdapter) SubmitProposal(ctx context.Context, sid string, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
	return a.core.Service.SubmitProposal(ctx, sid, p, nil)
}

func (a executionServiceAdapter) DispatchPendingEffect(ctx context.Context, st *session.State, execID, runID string, attempt uint32) (bool, error) {
	return a.core.DispatchPendingEffect(ctx, st, execID, runID, attempt)
}

type v2LoopKey struct {
	businessLine, name string
}

type v2LoopRegistry map[v2LoopKey]runtime.ExecutionLoop

type v2LoopClient struct {
	server  extloop.Server
	decider decider.Client
}

func newV2LoopRegistry(reg *extloop.Registry, logger *slog.Logger) v2LoopRegistry {
	out := make(v2LoopRegistry)
	for _, srv := range reg.Servers() {
		if !srv.IsV2() {
			continue
		}
		out[v2LoopKey{srv.BusinessLine, srv.Name}] = &v2LoopClient{
			server: srv,
			decider: decider.Client{
				URL:     srv.URL,
				Headers: maps.Clone(srv.Headers),
				HTTP:    reg.HTTPClient(),
				Profile: decider.StandardProfile(decider.TierL0Mediated),
				Audit: func(ctx context.Context, a decider.Audit) {
					if logger != nil {
						logger.InfoContext(ctx, "external execution decision",
							"business_line", srv.BusinessLine, "loop", srv.Name,
							"session", a.SessionID, "execution", a.ExecID,
							"guarantee_tier", a.GuaranteeTier, decider.UnmanagedEffects, a.UnmanagedSideEffectsPossible)
					}
				},
			},
		}
	}
	return out
}

func (r v2LoopRegistry) ExecutionLoop(businessLine, name string) (runtime.ExecutionLoop, bool, error) {
	c, ok := r[v2LoopKey{businessLine, name}]
	return c, ok, nil
}

func (c *v2LoopClient) Decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	return c.decider.HandleDecide(ctx, req)
}

func (c *v2LoopClient) DecideStream(ctx context.Context, req *v1.DecideRequest, onDelta func(decider.DraftDelta)) (*v1.Proposal, error) {
	return c.decider.HandleDecideStream(ctx, req, onDelta)
}

func (c *v2LoopClient) Timeout() time.Duration {
	return c.server.Timeout
}

func (c *v2LoopClient) MaxBarrierRetries() int {
	if c.server.MaxBarrierRetries < 0 {
		return extloop.DefaultMaxBarrierRetries
	}
	return c.server.MaxBarrierRetries
}

func (c *v2LoopClient) Debounce() time.Duration {
	return c.server.Debounce
}
