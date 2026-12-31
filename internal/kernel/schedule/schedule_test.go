package schedule

import (
	"errors"
	"testing"
	"time"
)

func TestValidateAndParseDueAt(t *testing.T) {
	now := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)

	got, err := ValidateDueAt(now.Add(time.Hour), now)
	if err != nil || !got.Equal(now.Add(time.Hour)) {
		t.Fatalf("ValidateDueAt = (%v, %v)", got, err)
	}
	if _, err := ValidateDueAt(time.Time{}, now); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for zero time, got %v", err)
	}
	if _, err := ValidateDueAt(now, now); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for past/equal time, got %v", err)
	}
	if _, err := ValidateDueAt(now.Add(MaxHorizon+time.Second), now); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid beyond horizon, got %v", err)
	}

	parsed, err := ParseDueAt("2026-06-01T12:30:00+02:00", now)
	if err != nil || !parsed.Equal(time.Date(2026, 6, 1, 10, 30, 0, 0, time.UTC)) {
		t.Fatalf("ParseDueAt = (%v, %v)", parsed, err)
	}
	if _, err := ParseDueAt("not-a-time", now); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for malformed timestamp, got %v", err)
	}
}
