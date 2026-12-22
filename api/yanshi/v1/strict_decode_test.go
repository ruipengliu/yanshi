package yanshiv1

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const minimalProposal = `"proposalId":"p","execId":"e","execEpoch":"1","barrier":1,"control":{"kind":1}`
const minimalCapability = `"capabilityId":"cap","capabilityVersion":"1","canonicalizerVersion":"jcs-1"`

func TestStrictContractJSON(t *testing.T) {
	valid := "{" + minimalProposal + `,"optionalMeta":{"future":"yes"},"intents":[{"intentId":"i","kind":2,"optionalMeta":{"future":"yes"}}],"mandatory":[{"kind":"recognized","version":1}]}`
	validate := func(m *MandatoryConstraint) bool { return m.GetKind() == "recognized" && m.GetVersion() == 1 }
	proposal, err := DecodeProposalJSON([]byte(valid), validate)
	if err != nil || proposal.GetOptionalMeta()["future"] != "yes" || len(proposal.GetIntents()) != 1 {
		t.Fatalf("valid proposal: %v", err)
	}

	for name, invalid := range map[string]string{
		"unknown proposal field":       "{" + minimalProposal + `,"future":1}`,
		"duplicate field alias":        "{" + minimalProposal + `,"proposal_id":"other"}`,
		"unknown intent field":         "{" + minimalProposal + `,"intents":[{"intentId":"i","kind":2,"future":1}]}`,
		"unknown projection field":     "{" + minimalProposal + `,"intents":[{"intentId":"i","kind":2,"safetyProjection":{"future":1}}]}`,
		"unknown enum name":            "{" + minimalProposal + `,"intents":[{"intentId":"i","kind":"EFFECT_KIND_FUTURE"}]}`,
		"unknown barrier number":       "{" + strings.Replace(minimalProposal, `"barrier":1`, `"barrier":99`, 1) + "}",
		"unknown control number":       "{" + strings.Replace(minimalProposal, `"kind":1`, `"kind":99`, 1) + "}",
		"unspecified intent":           "{" + minimalProposal + `,"intents":[{"intentId":"i","kind":0}]}`,
		"unknown kind of mandatory":    "{" + minimalProposal + `,"mandatory":[{"kind":"future","version":1}]}`,
		"unknown version of mandatory": "{" + minimalProposal + `,"mandatory":[{"kind":"recognized","version":99}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := DecodeProposalJSON([]byte(invalid), validate)
			assertRejected(t, got, err)
		})
	}
	got, err := DecodeProposalJSON([]byte(valid), nil)
	assertRejected(t, got, err)

	spec, err := DecodeAdapterCapabilitySpecJSON([]byte("{" + minimalCapability + `,"optionalMeta":{"future":"yes"}}`))
	if err != nil || spec.GetIdempotencyMode() != IdempotencyMode_IDEMPOTENCY_MODE_NONE ||
		spec.GetReconcileMode() != ReconcileMode_RECONCILE_MODE_NONE || spec.GetCancelMode() != CancelMode_CANCEL_MODE_NONE {
		t.Fatalf("unspecified modes did not default to NONE: %v", err)
	}
	for _, extra := range []string{`,"cancelMode":99`, `,"future":1`, `,"idempotencyMode":"IDEMPOTENCY_MODE_KEYED_RETRY"`} {
		got, err := DecodeAdapterCapabilitySpecJSON([]byte("{" + minimalCapability + extra + "}"))
		assertRejected(t, got, err)
	}
	intent, err := DecodeEffectIntentJSON([]byte(`{"intentId":"i","kind":2,"future":1}`), nil)
	assertRejected(t, intent, err)
}

func TestStrictContractProto(t *testing.T) {
	intent := &EffectIntent{IntentId: "i", Kind: EffectKind_EFFECT_KIND_OUTPUT, OptionalMeta: map[string]string{"future": "ok"}}
	p := &Proposal{
		ProposalId: "p", ExecId: "e", ExecEpoch: 1, Barrier: CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &WaitOrDone{Kind: WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE},
		Intents: []*EffectIntent{intent},
	}
	body, err := proto.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeProposalProto(body, nil)
	if err != nil || !proto.Equal(got, p) {
		t.Fatalf("valid binary proposal: %v", err)
	}

	for name, raw := range map[string][]byte{
		"unknown root field": appendWireVarint(body, 150, 1),
		"unknown enum":       appendWireVarint(body, 6, 99),
		"truncated enum":     appendWireVarint(body, 6, 1<<32|1),
		"overwritten enum":   append(appendWireVarint(nil, 6, 99), body...),
	} {
		t.Run(name, func(t *testing.T) {
			got, err := DecodeProposalProto(raw, nil)
			assertRejected(t, got, err)
		})
	}

	intent.SafetyProjection = &SafetyProjection{}
	intent.SafetyProjection.ProtoReflect().SetUnknown(appendWireVarint(nil, 99, 1))
	body, err = proto.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	got, err = DecodeProposalProto(body, nil)
	assertRejected(t, got, err)
	rawIntent, err := proto.Marshal(intent)
	if err != nil {
		t.Fatal(err)
	}
	decodedIntent, err := DecodeEffectIntentProto(rawIntent, nil)
	assertRejected(t, decodedIntent, err)

	spec := &AdapterCapabilitySpec{CapabilityId: "cap", CapabilityVersion: "1", CanonicalizerVersion: "jcs-1"}
	rawSpec, err := proto.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	decodedSpec, err := DecodeAdapterCapabilitySpecProto(rawSpec)
	if err != nil || decodedSpec.GetReconcileMode() != ReconcileMode_RECONCILE_MODE_NONE {
		t.Fatalf("valid binary capability: %v", err)
	}
	decodedSpec, err = DecodeAdapterCapabilitySpecProto(appendWireVarint(rawSpec, 6, 99))
	assertRejected(t, decodedSpec, err)
}

func appendWireVarint(raw []byte, field protowire.Number, value uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(slices.Clone(raw), field, protowire.VarintType), value)
}

func assertRejected[T any](t *testing.T, got *T, err error) {
	t.Helper()
	var rejection *ContractDecodeError
	if got != nil || !errors.As(err, &rejection) {
		t.Fatalf("strict decode returned a message or an untyped error: %v", err)
	}
}
