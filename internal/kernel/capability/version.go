package capability

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
)

// ToolVersion 返回目录能力在 v2 执行契约中对应的权威版本描述（按声明与目标确定性计算指纹）。
func ToolVersion(tool Tool) *v1.CapabilityVersion {
	targetID := tool.NodeID
	if capname.IsSandboxNode(targetID) {
		targetID = capname.SandboxLabel
	}
	spec := tool.Spec
	fields := []any{spec.Name, spec.Description, string(spec.InputSchema), spec.Idempotent, spec.ReadOnly,
		spec.Risk, targetID, tool.TargetID, tool.Capability, tool.Timeout}
	if len(spec.ApprovalParams) != 0 || spec.ApprovalRecipient != "" {
		fields = append(fields, spec.ApprovalParams, spec.ApprovalRecipient)
	}
	if len(spec.OptionalApprovalParams) != 0 {
		fields = append(fields, "optional_approval_params", spec.OptionalApprovalParams)
	}
	if spec.TaintGated {
		fields = append(fields, "taint_gated", true)
	}
	data, _ := json.Marshal(fields)
	return &v1.CapabilityVersion{
		CapabilityId:      spec.Name,
		CapabilityVersion: fmt.Sprintf("cap:%x", sha256.Sum256(data)),
	}
}
