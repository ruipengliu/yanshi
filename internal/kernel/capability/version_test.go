package capability

import (
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// 非门控工具须与加入 TaintGated 前的存量指纹一致。
func TestToolVersionTaintGated(t *testing.T) {
	tool := Tool{Spec: Spec{Name: "write", Risk: v2.Risk_RISK_LOW, ApprovalParams: []string{"amount"}, ApprovalRecipient: "receiver", OptionalApprovalParams: []string{"note"}}}
	if got := ToolVersion(tool).CapabilityVersion; got != "cap:b916b25cf576368eff014d8889295378dc1dd38c0b62ce19c785087b17450bf9" {
		t.Fatalf("原版本变化 %s", got)
	}
	tool.Spec.TaintGated = true
	if got := ToolVersion(tool).CapabilityVersion; got != "cap:7db5d17fe1482dcb3ad686ddb29b6be2f0a389a025d3c61b3f9d4fab3be67826" {
		t.Fatalf("门控版本不符 %s", got)
	}
}
