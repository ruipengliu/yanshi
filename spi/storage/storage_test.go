package storage

import (
	"slices"
	"testing"
)

func TestParseSlotSpec(t *testing.T) {
	got, err := ParseSlotSpec("256, 0-3, 2-4")
	if err != nil {
		t.Fatalf("ParseSlotSpec: %v", err)
	}
	want := []int{0, 1, 2, 3, 4, 256}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for _, bad := range []string{"", "1024", "-1", "5-2", "0-1024", "abc", "1,,2"} {
		if _, err := ParseSlotSpec(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestScopeValidate(t *testing.T) {
	if err := (Scope{}).Validate(); err == nil {
		t.Fatal("expected error on empty SessionID")
	}
	if err := (Scope{SessionID: "ses_1"}).Validate(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}
