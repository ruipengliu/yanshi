package yanshiv1

import (
	"testing"
)

func TestMandatoryRegistry(t *testing.T) {
	var nilReg *MandatoryRegistry
	if nilReg.Accepts(&MandatoryConstraint{Kind: "k", Version: 1}) {
		t.Fatal("nil registry must fail closed")
	}

	reg := NewMandatoryRegistry()
	if err := reg.Register("", 1, func(*MandatoryConstraint) bool { return true }); err == nil {
		t.Fatal("expected error for empty kind")
	}
	if err := reg.Register(" pad ", 1, func(*MandatoryConstraint) bool { return true }); err == nil {
		t.Fatal("expected error for whitespace-padded kind")
	}
	if err := reg.Register("k", 0, func(*MandatoryConstraint) bool { return true }); err == nil {
		t.Fatal("expected error for version 0")
	}
	if err := reg.Register("k", 1, nil); err == nil {
		t.Fatal("expected error for nil rule")
	}
	if err := reg.RegisterBytes("k", 1, nil); err == nil {
		t.Fatal("expected error for nil bytes check")
	}

	err := reg.Register("acme.guard", 2, func(c *MandatoryConstraint) bool {
		ok := string(c.GetValue()) == "strict"
		c.Value = []byte("mutated")
		return ok
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := reg.Register("acme.guard", 2, func(*MandatoryConstraint) bool { return true }); err == nil {
		t.Fatal("expected duplicate registration error")
	}
	if err := reg.RegisterBytes("acme.bytes", 1, func(b []byte) bool { return len(b) == 2 && b[0] == 0xAA }); err != nil {
		t.Fatalf("RegisterBytes: %v", err)
	}

	c := &MandatoryConstraint{Kind: "acme.guard", Version: 2, Value: []byte("strict")}
	if !reg.Accepts(c) {
		t.Fatal("expected registered constraint to be accepted")
	}
	if string(c.GetValue()) != "strict" {
		t.Fatalf("constraint mutated by rule: got %q", c.GetValue())
	}
	if reg.Accepts(&MandatoryConstraint{Kind: "acme.guard", Version: 1, Value: []byte("strict")}) {
		t.Fatal("unregistered version must be rejected")
	}
	if reg.Accepts(&MandatoryConstraint{Kind: "acme.unknown", Version: 2, Value: []byte("strict")}) {
		t.Fatal("unregistered kind must be rejected")
	}

	if ComposeMandatory().Accepts(c) {
		t.Fatal("empty ComposeMandatory must fail closed")
	}
	if ComposeMandatory(nil).Accepts(c) {
		t.Fatal("all-nil ComposeMandatory must fail closed")
	}

	extra := NewMandatoryRegistry()
	if err := extra.RegisterBytes("acme.extra", 1, func(b []byte) bool { return string(b) == "ok" }); err != nil {
		t.Fatalf("extra.RegisterBytes: %v", err)
	}
	composed := ComposeMandatory(reg.Validator(), extra.Validator())
	if !composed.Accepts(c) {
		t.Fatal("expected composed validator to accept first registry constraint")
	}
	if !composed.Accepts(&MandatoryConstraint{Kind: "acme.extra", Version: 1, Value: []byte("ok")}) {
		t.Fatal("expected composed validator to accept second registry constraint")
	}
	if composed.Accepts(&MandatoryConstraint{Kind: "acme.extra", Version: 1, Value: []byte("bad")}) {
		t.Fatal("expected composed validator to reject invalid value")
	}

	raw := `{"proposal_id":"p1","exec_id":"e1","exec_epoch":"1","barrier":"COMMIT_BARRIER_NO_UNCONSUMED_FACTS","control":{"kind":"EXECUTION_CONTROL_KIND_DONE"},"mandatory":[{"kind":"acme.guard","version":2,"value":"c3RyaWN0"},{"kind":"acme.extra","version":1,"value":"b2s="}]}`
	p, err := DecodeProposalJSON([]byte(raw), composed)
	if err != nil {
		t.Fatalf("DecodeProposalJSON: %v", err)
	}
	if _, err := ValidateProposal(p, composed); err != nil {
		t.Fatalf("ValidateProposal: %v", err)
	}
	if _, err := ValidateProposal(p, reg.Validator()); err == nil {
		t.Fatal("expected ValidateProposal to reject missing acme.extra rule")
	}
}
