package controlledapproval_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

// TestControlledApprovalWorkflow demonstrates a pure-L0 Go Decider built with sdk/go/kernel:
//  1. Proposes a high-risk transfer capability with canonical RFC 8785 JCS digest binding;
//  2. Suspends with WaitEffects until the kernel collects human approval and executes the effect;
//  3. Resumes with the settled effect outcome and emits a final user-facing output.
func TestControlledApprovalWorkflow(t *testing.T) {
	decider := kernel.DeciderHandler{
		GuaranteeTier: kernel.TierL0Mediated,
		Decide: func(_ context.Context, req *v1.DecideRequest, _ kernel.DraftWriter) (*v1.Proposal, error) {
			for _, res := range req.GetEffectResults() {
				if res.GetEffectId() == "eff-transfer-1" && !res.GetInlineBody().GetIsError() {
					outIntent, err := kernel.NewOutputIntent("out-confirmed", "end_user", "Transfer approved and settled.")
					if err != nil {
						return nil, err
					}
					return kernel.NewProposal(req).
						ProposalID("prop-done").
						AddIntent(outIntent).
						Done().
						Build()
				}
			}

			capIntent, err := kernel.NewCapabilityIntent(
				"eff-transfer-1",
				"bank.transfer",
				"1",
				"acct-42",
				"ledger:acct-42",
				map[string]any{"amount": 500, "currency": "USD", "to": "acct-42"},
				&v1.SafetyProjection{Recipient: "acct-42", Texts: []string{"Transfer $500 USD to acct-42"}},
			)
			if err != nil {
				return nil, err
			}
			return kernel.NewProposal(req).
				ProposalID("prop-transfer").
				Barrier(v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS).
				AddIntent(capIntent).
				WaitEffects("eff-transfer-1").
				Build()
		},
	}

	srv := httptest.NewServer(decider.Handler())
	defer srv.Close()

	// Step 1: Negotiate protocol contract.
	negReq, _ := protojson.Marshal(&v1.NegotiateRequest{ProtocolMajor: 1, GuaranteeTier: kernel.TierL0Mediated})
	negResp, err := http.Post(srv.URL+"/negotiate", "application/json", bytes.NewReader(negReq))
	if err != nil || negResp.StatusCode != http.StatusOK {
		t.Fatalf("negotiate failed: status=%v err=%v", negResp, err)
	}
	_ = negResp.Body.Close()

	// Step 2: Turn 1 proposes the high-risk transfer and suspends waiting for effect settlement.
	turn1Body, _ := protojson.Marshal(&v1.DecideRequest{
		SessionId:    "s-bank-1",
		ExecId:       "e-1",
		BizVersion:   "v1",
		ExecEpoch:    1,
		StateRev:     0,
		ConsumedSeq:  0,
		FactsThrough: 1,
		NewFacts: []*v1.Event{{
			SessionId: "s-bank-1",
			Seq:       1,
		}},
	})
	turn1Resp, err := http.Post(srv.URL+"/decide", "application/json", bytes.NewReader(turn1Body))
	if err != nil || turn1Resp.StatusCode != http.StatusOK {
		t.Fatalf("turn 1 failed: status=%v err=%v", turn1Resp, err)
	}
	var p1 v1.Proposal
	if err := decodeProtoBody(turn1Resp, &p1); err != nil {
		t.Fatal(err)
	}
	if p1.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS || len(p1.GetIntents()) != 1 {
		t.Fatalf("unexpected turn 1 proposal: %+v", &p1)
	}

	// Step 3: Turn 2 resumes with the settled effect receipt and completes.
	turn2Body, _ := protojson.Marshal(&v1.DecideRequest{
		SessionId:    "s-bank-1",
		ExecId:       "e-1",
		BizVersion:   "v1",
		ExecEpoch:    1,
		StateRev:     1,
		ConsumedSeq:  4,
		FactsThrough: 4,
		EffectResults: []*v1.EffectResultView{{
			EffectId:   "eff-transfer-1",
			InlineBody: &v1.EffectResultBody{IsError: false},
		}},
	})
	turn2Resp, err := http.Post(srv.URL+"/decide", "application/json", bytes.NewReader(turn2Body))
	if err != nil || turn2Resp.StatusCode != http.StatusOK {
		t.Fatalf("turn 2 failed: status=%v err=%v", turn2Resp, err)
	}
	var p2 v1.Proposal
	if err := decodeProtoBody(turn2Resp, &p2); err != nil {
		t.Fatal(err)
	}
	if p2.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
		t.Fatalf("turn 2 control = %v, want DONE", p2.GetControl().GetKind())
	}
}

func decodeProtoBody(resp *http.Response, out *v1.Proposal) error {
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		return err
	}
	return protojson.Unmarshal(buf.Bytes(), out)
}
