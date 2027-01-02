package spi

import (
	"errors"
	"testing"
)

func TestRoles(t *testing.T) {
	roles := AllRoles()
	if len(roles) != 3 {
		t.Fatalf("AllRoles len = %d, want 3", len(roles))
	}
	for _, r := range roles {
		if !r.Valid() {
			t.Fatalf("role %q reported invalid", r)
		}
	}
	if Role("unknown").Valid() {
		t.Fatal("unknown role should be invalid")
	}
	// Modifying returned slice must not mutate global roles.
	roles[0] = "mutated"
	if AllRoles()[0] != RoleGateway {
		t.Fatal("AllRoles returned aliased slice")
	}
}

func TestRawConfigDecode(t *testing.T) {
	type sample struct {
		Host string
	}
	var got sample
	if err := EmptyRawConfig().Decode(&got); err != nil {
		t.Fatalf("empty decode failed: %v", err)
	}
	if err := EmptyRawConfig().Decode(nil); !errors.Is(err, ErrNilConfigTarget) {
		t.Fatalf("Decode(nil) = %v, want ErrNilConfigTarget", err)
	}
	raw := NewRawConfig(func(dst any) error {
		dst.(*sample).Host = "cloud.internal"
		return nil
	}, false)
	if raw.IsEmpty() {
		t.Fatal("expected non-empty raw config")
	}
	if err := raw.Decode(&got); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if got.Host != "cloud.internal" {
		t.Fatalf("Host = %q, want cloud.internal", got.Host)
	}
}

func TestError(t *testing.T) {
	base := errors.New("boom")
	err := NewError("config_invalid", "bad setting", base)
	if err.Code != "config_invalid" || err.SafeErrorCode() != "config_invalid" {
		t.Fatalf("Code=%q SafeErrorCode=%q", err.Code, err.SafeErrorCode())
	}
	if !errors.Is(err, base) {
		t.Fatal("Unwrap did not preserve base error")
	}
	if err.Error() != "config_invalid: bad setting" {
		t.Fatalf("Error() = %q", err.Error())
	}
}
