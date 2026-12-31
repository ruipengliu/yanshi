package controlledapproval

import (
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

const intentID = "transfer-request"

// 仅在首次决策时提出转账。恢复后使用内核分配的效果 ID 核对回执。
func transferProposal(req *v1.DecideRequest) (*v1.Proposal, error) {
	var version string
	for _, c := range req.GetCapabilities() {
		if c.GetCapabilityId() == "transfer" {
			version = c.GetCapabilityVersion()
		}
	}
	intent, err := kernel.NewCapabilityIntent(intentID, "transfer", version, "bank", "acct-dst", map[string]string{"amount": "500"}, &v1.SafetyProjection{Texts: []string{"Transfer 500"}})
	if err != nil {
		return nil, err
	}
	// 当前提案的效果尚未分配 ID，WaitEffects 不指定 ID 时等待本批效果。
	return kernel.NewProposal(req).Barrier(v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS).AddIntent(intent).WaitEffects().Build()
}

// 银行的业务规则要求单条明确的结算确认。
func confirmed(req *v1.DecideRequest, id string) bool {
	body := kernel.SuccessfulInlineResult(req, id)
	return len(body.GetContent()) == 1 && body.GetContent()[0].GetText().GetText() == "settled"
}
