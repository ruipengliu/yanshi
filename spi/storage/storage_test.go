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
