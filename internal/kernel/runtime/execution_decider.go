package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
)

// ToolVersion 返回目录能力在 v2 执行契约中对应的权威版本描述（按声明与目标确定性计算指纹）。
func ToolVersion(tool capability.Tool) *v2.CapabilityVersion {
	targetID := tool.NodeID
	if capname.IsSandboxNode(targetID) {
		targetID = capname.SandboxLabel
	}
	spec := tool.Spec
	fields := []any{spec.Name, spec.Description, string(spec.InputSchema), spec.Idempotent, spec.ReadOnly,
		spec.Risk, targetID, tool.Agent, tool.Capability, tool.Timeout}
	if len(spec.ApprovalParams) != 0 || spec.ApprovalRecipient != "" {
		fields = append(fields, spec.ApprovalParams, spec.ApprovalRecipient)
	}
	if len(spec.OptionalApprovalParams) != 0 {
		fields = append(fields, "optional_approval_params", spec.OptionalApprovalParams)
	}
	data, _ := json.Marshal(fields)
	return &v2.CapabilityVersion{
		CapabilityId:      spec.Name,
		CapabilityVersion: fmt.Sprintf("cap:%x", sha256.Sum256(data)),
	}
}

// AvailableCapabilityScope 返回目标在当前会话目录中可见的能力版本清单。
func AvailableCapabilityScope(ctx context.Context, catalog *capability.Catalog, targets target.Registry, st *session.State) ([]*v2.CapabilityVersion, error) {
	if catalog == nil || targets == nil || st == nil || st.Target == nil {
		return nil, nil
	}
	tgt, err := targets.Resolve(st.Created.GetBusinessLine(), st.Target.GetTargetId(), st.Target.GetVersion())
	if err != nil {
		return nil, err
	}
	tools, err := catalog.Tools(ctx, capability.Target{
		Scope:     node.Scope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser()},
		SessionID: st.SessionID,
	}, tgt.Capabilities)
	if err != nil {
		return nil, err
	}
	out := make([]*v2.CapabilityVersion, 0, len(tools))
	for _, tool := range tools {
		out = append(out, ToolVersion(tool))
	}
	return out, nil
}

// DispatchableExecutionTools 返回执行目标在实时权限收窄后可公开、可派发的能力清单。
func DispatchableExecutionTools(ctx context.Context, catalog *capability.Catalog, st *session.State, tgt *target.Target,
	current func(context.Context, *session.State) (policy.CapabilityScope, error)) ([]capability.Tool, error) {
	if catalog == nil || st == nil || tgt == nil {
		return nil, nil
	}
	tools, err := catalog.Tools(ctx, capability.Target{
		Scope:     node.Scope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser()},
		SessionID: st.SessionID,
	}, tgt.Capabilities)
	if err != nil {
		return nil, err
	}
	if current != nil {
		scope, err := current(ctx, st)
		if err != nil {
			return nil, err
		}
		if scope.Restricted {
			tools = filterToolsByScope(tools, scope.Allowed)
		}
	}
	ceiling := st.SessionTaintContext()
	if ceiling.RestrictCapabilities {
		tools = filterToolsByScope(tools, ceiling.CapabilityScope)
	}
	return tools, nil
}

// ExecutionCapabilities 返回经实时范围与污点收窄后的能力摘要。
func ExecutionCapabilities(ctx context.Context, catalog *capability.Catalog, st *session.State, tgt *target.Target,
	current func(context.Context, *session.State) (policy.CapabilityScope, error)) ([]*v2.CapabilitySummary, error) {
	tools, err := DispatchableExecutionTools(ctx, catalog, st, tgt, current)
	if err != nil {
		return nil, err
	}
	summaries := make([]*v2.CapabilitySummary, 0, len(tools))
	for _, tool := range tools {
		summaries = append(summaries, &v2.CapabilitySummary{
			CapabilityId:      tool.Spec.Name,
			CapabilityVersion: ToolVersion(tool).GetCapabilityVersion(),
			Description:       tool.Spec.Description,
			ParamsSchemaJson:  tool.Spec.InputSchema,
		})
	}
	return summaries, nil
}

func filterToolsByScope(tools []capability.Tool, scope []*v2.CapabilityVersion) []capability.Tool {
	var out []capability.Tool
	for _, tool := range tools {
		v := ToolVersion(tool)
		if len(policy.IntersectCapabilityScope([]*v2.CapabilityVersion{v}, scope)) > 0 {
			out = append(out, tool)
		}
	}
	return out
}
