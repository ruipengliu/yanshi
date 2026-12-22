package main

import (
	"context"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/askuser"
	"yanshi/internal/agentview"
	"yanshi/internal/capability"
	"yanshi/internal/mcpcap"
	"yanshi/internal/model"
	"yanshi/internal/node"
	"yanshi/internal/replay"
	"yanshi/internal/runtime"
	"yanshi/internal/session"
)

type catalogFacts struct {
	Local          []capability.Spec        `json:"local"`
	Nodes          recordedNodes            `json:"nodes"`
	Agents         recordedAgents           `json:"agents"`
	MCP            mcpcap.RecordedCatalog   `json:"mcp"`
	Sandbox        *sandboxFacts            `json:"sandbox,omitempty"`
	DefaultTimeout time.Duration            `json:"default_timeout_ns,omitempty"`
	AskTimeout     time.Duration            `json:"ask_timeout_ns,omitempty"`
	CurrentScope   *[]*v1.CapabilityVersion `json:"current_scope,omitempty"`
}

type sandboxFacts struct {
	NodeID string               `json:"node_id"`
	Specs  []*v1.CapabilitySpec `json:"specs"`
}

type recordedNodes []*node.Info

func (r recordedNodes) List(_ context.Context, scope node.Scope) ([]*node.Info, error) {
	return slices.DeleteFunc(slices.Clone(r), func(info *node.Info) bool {
		return info == nil || info.Scope != scope
	}), nil
}

// recordedAgents 是采集时该 Session 的授权范围内可委托 Agent 的目录。
type recordedAgents []capability.AgentInfo

func (r recordedAgents) Agents(_, _ string) []capability.AgentInfo { return r }

func (f *catalogFacts) tools(ctx context.Context, st *session.State, def *agentview.Definition, agents agentview.Directory) ([]model.ToolSpec, error) {
	if f == nil {
		return nil, replay.ErrOriginalUnavailable
	}
	local := make([]capability.Capability, len(f.Local))
	for i, spec := range f.Local {
		local[i] = capability.Func{S: spec}
	}
	catalog := &capability.Catalog{
		Local: capability.NewRegistry(local...), Nodes: f.Nodes, Agents: f.Agents, MCP: f.MCP,
		UserTools:      map[string]capability.UserTool{askuser.Capability: askuser.Tool()},
		DefaultTimeout: f.DefaultTimeout, UserTimeout: f.AskTimeout,
	}
	if sb := f.Sandbox; sb != nil {
		catalog.Sandbox = &capability.SandboxTools{Specs: sb.Specs, NodeID: func(string) string { return sb.NodeID }}
	}
	current := func(context.Context, *session.State) ([]*v1.CapabilityVersion, error) {
		if f.CurrentScope == nil {
			return nil, replay.ErrOriginalUnavailable
		}
		return *f.CurrentScope, nil
	}
	summaries, err := runtime.ExecutionCapabilities(ctx, catalog, agents, st, def, current)
	if err != nil {
		return nil, err
	}
	var tools []model.ToolSpec
	for _, spec := range summaries {
		tools = append(tools, model.ToolSpec{Name: spec.GetCapabilityId(), Description: spec.GetDescription(), InputSchema: spec.GetParamsSchemaJson()})
	}
	return tools, nil
}
