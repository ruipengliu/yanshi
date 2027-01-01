package transition

import (
	"errors"
	"testing"
	"time"
)

func TestValidateAndParseScheduleDueAt(t *testing.T) {
	now := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)

	got, err := ValidateScheduleDueAt(now.Add(time.Hour), now)
	if err != nil || !got.Equal(now.Add(time.Hour)) {
		t.Fatalf("ValidateScheduleDueAt = (%v, %v)", got, err)
	}
	if _, err := ValidateScheduleDueAt(time.Time{}, now); !errors.Is(err, ErrScheduleInvalid) {
		t.Fatalf("expected ErrScheduleInvalid for zero time, got %v", err)
	}
	if _, err := ValidateScheduleDueAt(now, now); !errors.Is(err, ErrScheduleInvalid) {
		t.Fatalf("expected ErrScheduleInvalid for past/equal time, got %v", err)
	}
	if _, err := ValidateScheduleDueAt(now.Add(MaxScheduleHorizon+time.Second), now); !errors.Is(err, ErrScheduleInvalid) {
		t.Fatalf("expected ErrScheduleInvalid beyond horizon, got %v", err)
	}

	parsed, err := ParseScheduleDueAt("2026-06-01T12:30:00+02:00", now)
	if err != nil || !parsed.Equal(time.Date(2026, 6, 1, 10, 30, 0, 0, time.UTC)) {
		t.Fatalf("ParseScheduleDueAt = (%v, %v)", parsed, err)
	}
	if _, err := ParseScheduleDueAt("not-a-time", now); !errors.Is(err, ErrScheduleInvalid) {
		t.Fatalf("expected ErrScheduleInvalid for malformed timestamp, got %v", err)
	}
}
