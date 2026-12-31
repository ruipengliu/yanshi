package yanshiv1_test

import (
	"errors"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestStrictDecodersV1(t *testing.T) {
	line, err := v1.DecodeDecideStreamLineJSON([]byte(`{"delta":{"text":"hello","reasoning":"think"}}`), nil)
	if err != nil || line.GetDelta().GetText() != "hello" {
		t.Fatalf("delta line = %v, %v", line, err)
	}
	propLine, err := v1.DecodeDecideStreamLineJSON([]byte(`{"proposal":{"proposalId":"p1","execId":"e1","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"}}}`), nil)
	if err != nil || propLine.GetProposal().GetExecId() != "e1" {
		t.Fatalf("proposal line = %v, %v", propLine, err)
	}
	var ce *v1.ContractDecodeError
	if _, err := v1.DecodeProposalJSON([]byte(`{"proposalId":"p1","execId":"e1","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"},"unknownField":true}`), nil); !errors.As(err, &ce) {
		t.Fatalf("expected ContractDecodeError on unknown field, got %v", err)
	}
}

func TestMandatoryValidatorCannotRewriteContract(t *testing.T) {
	replace := func(c *v1.MandatoryConstraint) bool { c.Kind = "other"; c.Value[0] = 'z'; return true }
	raw := []byte(`{"proposalId":"p1","execId":"e1","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"},"mandatory":[{"kind":"one","version":1,"value":"YQ=="}]}`)
	p, err := v1.DecodeProposalJSON(raw, replace)
	if err != nil {
		t.Fatal(err)
	}
	c := p.GetMandatory()[0]
	if c.Kind != "one" || string(c.Value) != "a" {
		t.Error("validator rewrote proposal")
	}
	c = &v1.MandatoryConstraint{Kind: "one", Version: 1, Value: []byte("a")}
	req := &v1.DecideRequest{NewFacts: []*v1.Event{{Envelope: &v1.EventEnvelope{Mandatory: []*v1.MandatoryConstraint{c}}}}}
	if err := v1.ValidateFactConstraints(req, replace); err != nil || c.Kind != "one" || string(c.Value) != "a" {
		t.Errorf("validator rewrote input fact, err=%v", err)
	}
}
