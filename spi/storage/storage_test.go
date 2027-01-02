package storage

import "testing"

func TestScopeValidate(t *testing.T) {
	if err := (Scope{}).Validate(); err == nil {
		t.Fatal("expected error on empty SessionID")
	}
	if err := (Scope{SessionID: "ses_1"}).Validate(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestTargetFilterMatch(t *testing.T) {
	if !(TargetFilter{Only: "bot"}).Match("bot") || (TargetFilter{Only: "bot"}).Match("other") {
		t.Fatal("Only filter mismatch")
	}
	if (TargetFilter{Except: []string{"bot"}}).Match("bot") || !(TargetFilter{Except: []string{"bot"}}).Match("other") {
		t.Fatal("Except filter mismatch")
	}
}

func TestValidateOutboxEnvelope(t *testing.T) {
	ordinaryKinds := []OutboxKind{
		OutboxExecutionCompleted,
		OutboxExecutionFailed,
		OutboxSessionClosed,
	}
	for _, k := range ordinaryKinds {
		ok := OutboxEnvelope{
			EnvelopeID:   OutboxID("ses_1", 1, k),
			BusinessLine: "acme",
			SessionID:    "ses_1",
			Seq:          1,
			Kind:         k,
		}
		if err := ValidateOutboxEnvelope(ok); err != nil {
			t.Fatalf("ordinary kind %q rejected: %v", k, err)
		}
		withEffect := ok
		withEffect.EffectID = "eff_1"
		if err := ValidateOutboxEnvelope(withEffect); err == nil {
			t.Fatalf("ordinary kind %q with EffectID should fail", k)
		}
	}

	effectKinds := []OutboxKind{
		OutboxApprovalRequested,
		OutboxInteractionPending,
		OutboxEffectUnknown,
		OutboxEffectReconciled,
		OutboxEffectReconciledAfterClose,
	}
	for _, k := range effectKinds {
		ok := OutboxEnvelope{
			EnvelopeID:   OutboxID("ses_1", 2, k),
			BusinessLine: "acme",
			SessionID:    "ses_1",
			Seq:          2,
			Kind:         k,
			EffectID:     "eff_1",
		}
		if err := ValidateOutboxEnvelope(ok); err != nil {
			t.Fatalf("effect kind %q rejected: %v", k, err)
		}
		withoutEffect := ok
		withoutEffect.EffectID = ""
		if err := ValidateOutboxEnvelope(withoutEffect); err == nil {
			t.Fatalf("effect kind %q without EffectID should fail", k)
		}
	}
}
