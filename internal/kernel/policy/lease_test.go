package policy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestAuthorityLeaseReuseAndInvalidationFallback(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFake(now)
	dirty := false
	stopped := 0
	lease := NewAuthorityLease(AuthorityWatch{
		Trusted: true,
		Poll:    func() bool { return dirty },
		Stop:    func() { stopped++ },
	}, clk, 2*time.Second)
	defer lease.Close()

	calls := 0
	verify := func(context.Context) (time.Time, error) {
		calls++
		return time.Time{}, nil
	}

	// First check populates lease; second check within TTL reuses it.
	if err := lease.Check(t.Context(), verify); err != nil {
		t.Fatalf("1st check: %v", err)
	}
	clk.Advance(time.Second)
	if err := lease.Check(t.Context(), verify); err != nil {
		t.Fatalf("2nd check: %v", err)
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}

	// Signal mid-check forces re-verify and downgrades permanently to direct checks.
	calls = 0
	clk.Advance(2 * time.Second)
	if err := lease.Check(t.Context(), func(context.Context) (time.Time, error) {
		calls++
		if calls == 1 {
			dirty = true
		}
		return time.Time{}, nil
	}); err != nil {
		t.Fatalf("invalidation retry check: %v", err)
	}
	if calls != 2 || stopped != 1 {
		t.Fatalf("after mid-check signal: calls=%d stopped=%d, want 2, 1", calls, stopped)
	}

	// Subsequent check verifies directly without caching.
	if err := lease.Check(t.Context(), verify); err != nil {
		t.Fatalf("direct fallback check: %v", err)
	}
	if calls != 3 {
		t.Fatalf("expected direct fallback check, calls=%d", calls)
	}
}

func TestAuthorityLeaseRespectsTighterExpiry(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFake(now)
	lease := NewAuthorityLease(AuthorityWatch{
		Trusted: true,
		Poll:    func() bool { return false },
		Stop:    func() {},
	}, clk, 2*time.Second)
	defer lease.Close()

	calls := 0
	if err := lease.Check(t.Context(), func(context.Context) (time.Time, error) {
		calls++
		return clk.Now().Add(500 * time.Millisecond), nil
	}); err != nil {
		t.Fatalf("1st check: %v", err)
	}
	clk.Advance(600 * time.Millisecond)
	if err := lease.Check(t.Context(), func(context.Context) (time.Time, error) {
		calls++
		return clk.Now().Add(500 * time.Millisecond), nil
	}); err != nil {
		t.Fatalf("2nd check after expiry: %v", err)
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
	}

	// Advance past previous lease; already expired during verification fails closed.
	clk.Advance(600 * time.Millisecond)
	err := lease.Check(t.Context(), func(context.Context) (time.Time, error) {
		return clk.Now().Add(-time.Millisecond), nil
	})
	if !errors.Is(err, ErrAuthorityLeaseExpired) {
		t.Fatalf("expired check err = %v, want ErrAuthorityLeaseExpired", err)
	}
}
