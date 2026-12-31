package controlledapproval

import (
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

// 独立运行时只需要公开模块。模拟从持久历史恢复的决策请求。
func TestRecoveredTransfer(t *testing.T) {
	first := &v1.DecideRequest{
		SessionId: "s", ExecId: "x", BizVersion: "v1", ExecEpoch: 1,
		Capabilities: []*v1.CapabilitySummary{{CapabilityId: "transfer", CapabilityVersion: "v1"}},
	}
	proposal, err := transferProposal(first)
	if err != nil {
		t.Fatal(err)
	}
	if len(proposal.GetIntents()) != 1 || proposal.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS {
		t.Fatal("expected one intent and a wait for evidence")
	}

	var req v1.DecideRequest
	err = protojson.Unmarshal([]byte(`{
      "sessionId":"s", "execId":"x", "bizVersion":"v1", "execEpoch":"2", "factsThrough":"1",
      "newFacts":[{"sessionId":"s","seq":"1","effectEvidenceRecorded":{
        "effectId":"payment","outcomeKnowledge":"OUTCOME_KNOWLEDGE_SUCCEEDED",
        "evidenceRef":"artifact://receipt","evidenceSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      }}],
      "effectResults":[{"effectId":"payment","evidenceRef":"artifact://receipt",
        "evidenceSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "inlineBody":{"content":[{"text":{"text":"settled"}}]}
      }]
    }`), &req)
	if err != nil {
		t.Fatal(err)
	}
	if !confirmed(&req, "payment") {
		t.Fatal("expected settled transfer")
	}
	req.EffectResults[0].InlineBody.Content[0].GetText().Text = "received"
	if confirmed(&req, "payment") {
		t.Fatal("received does not mean settled")
	}
}
