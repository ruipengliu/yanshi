package yanshiv2_test

import (
	"errors"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func TestStrictDecodersV2(t *testing.T) {
	line, err := v2.DecodeDecideStreamLineJSON([]byte(`{"delta":{"text":"hello","reasoning":"think"}}`), nil)
	if err != nil || line.GetDelta().GetText() != "hello" {
		t.Fatalf("delta line = %v, %v", line, err)
	}
	propLine, err := v2.DecodeDecideStreamLineJSON([]byte(`{"proposal":{"proposalId":"p1","execId":"e1","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"}}}`), nil)
	if err != nil || propLine.GetProposal().GetExecId() != "e1" {
		t.Fatalf("proposal line = %v, %v", propLine, err)
	}
	var ce *v2.ContractDecodeError
	if _, err := v2.DecodeProposalJSON([]byte(`{"proposalId":"p1","execId":"e1","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"},"unknownField":true}`), nil); !errors.As(err, &ce) {
		t.Fatalf("expected ContractDecodeError on unknown field, got %v", err)
	}
	if _, err := v2.DecodePrepareCallResponseJSON([]byte(`{"model":"volc/rt","voice":"v1","instructions":"hi"}`)); err != nil {
		t.Fatalf("valid PrepareCallResponse rejected: %v", err)
	}
	if _, err := v2.DecodePrepareCallResponseJSON([]byte(`{"voice":"v1"}`)); !errors.As(err, &ce) {
		t.Fatalf("expected ContractDecodeError for missing model, got %v", err)
	}
}
