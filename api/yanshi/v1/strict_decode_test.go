package yanshiv1_test

import (
	"errors"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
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

func TestStrictBinaryRejectsDuplicateMapKeys(t *testing.T) {
	base, err := proto.Marshal(&v1.Proposal{
		ProposalId: "p1",
		ExecId:     "e1",
		ExecEpoch:  1,
		Barrier:    v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:    &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Append two optional_meta (field 13) map entries sharing the same key "k".
	makeEntry := func(k, val string) []byte {
		var entry []byte
		entry = protowire.AppendTag(entry, 1, protowire.BytesType)
		entry = protowire.AppendString(entry, k)
		entry = protowire.AppendTag(entry, 2, protowire.BytesType)
		entry = protowire.AppendString(entry, val)
		var field []byte
		field = protowire.AppendTag(field, 13, protowire.BytesType)
		field = protowire.AppendBytes(field, entry)
		return field
	}
	dup := append(append(append([]byte(nil), base...), makeEntry("k", "v1")...), makeEntry("k", "v2")...)
	var ce *v1.ContractDecodeError
	if _, err := v1.DecodeProposalProto(dup, nil); !errors.As(err, &ce) {
		t.Fatalf("expected ContractDecodeError for duplicate map key, got %v", err)
	}
	// Distinct keys decode cleanly.
	okBytes := append(append(append([]byte(nil), base...), makeEntry("k1", "v1")...), makeEntry("k2", "v2")...)
	p, err := v1.DecodeProposalProto(okBytes, nil)
	if err != nil || p.GetOptionalMeta()["k1"] != "v1" || p.GetOptionalMeta()["k2"] != "v2" {
		t.Fatalf("distinct map keys failed: p=%v err=%v", p, err)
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
