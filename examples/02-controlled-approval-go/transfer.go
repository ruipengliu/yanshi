package controlledapproval

import (
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

const intentID = "transfer-request"

type transferParams struct {
	Amount string `json:"amount"`
}

var transferSpec = kernel.DefineCapability("transfer", "", func(transferParams) (kernel.CapabilityBinding, error) {
	return kernel.CapabilityBinding{
		Recipient: "bank",
		Resource:  "acct-dst",
		Texts:     []string{"Transfer 500"},
	}, nil
})

// 仅在首次决策时提出转账。恢复后使用内核分配的效果 ID 核对回执。
func transferProposal(req *v1.DecideRequest) (*v1.Proposal, error) {
	intent, err := transferSpec.IntentFor(req, intentID, transferParams{Amount: "500"})
	if err != nil {
		return nil, err
	}
	// 当前提案的效果尚未分配 ID，WaitEffects 不指定 ID 时等待本批效果。
	return kernel.NewProposal(req).Barrier(v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS).AddIntent(intent).WaitEffects().Build()
}

// 银行的业务规则要求单条明确的结算确认。
func confirmed(req *v1.DecideRequest, id string) bool {
	outcome, ok := kernel.LatestEffectOutcome(req, id)
	if !ok {
		return false
	}
	settled, err := kernel.MatchEffectOutcome(outcome, kernel.EffectOutcomeMatcher[bool]{
		Pending:          func(kernel.EffectOutcome) bool { return false },
		FailedConfirmed:  func(kernel.EffectOutcome) bool { return false },
		Unknown:          func(kernel.EffectOutcome) bool { return false },
		ConflictedReview: func(kernel.EffectOutcome) bool { return false },
		Succeeded: func(_ kernel.EffectOutcome, body *v1.EffectResultBody) bool {
			return len(body.GetContent()) == 1 && body.GetContent()[0].GetText().GetText() == "settled"
		},
	})
	return err == nil && settled
}
