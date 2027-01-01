package policy

import (
	"context"
	"errors"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

// DefaultStreamAuthorityLease bounds how long a streaming path may reuse an authority check
// while backed by a trusted push watch. Any invalidation signal or expiry revokes it immediately.
const DefaultStreamAuthorityLease = 2 * time.Second

// ErrAuthorityLeaseExpired indicates that an authority check expired before verification completed.
var ErrAuthorityLeaseExpired = errors.New("policy: stream authority lease expired during verification")

// AuthorityLease caches an authority verification briefly while a trusted AuthorityWatch is live.
// When the watch is untrusted, disconnected, or signals a change, it fails closed to per-call checks.
type AuthorityLease struct {
	watch    AuthorityWatch
	watching bool
	clk      clock.Clock
	ttl      time.Duration
	until    time.Time
}

// NewAuthorityLease constructs an AuthorityLease backed by watch.
// Call Close when the associated stream ends to release underlying watch resources.
func NewAuthorityLease(watch AuthorityWatch, clk clock.Clock, ttl time.Duration) *AuthorityLease {
	if clk == nil {
		clk = clock.Real{}
	}
	if ttl <= 0 {
		ttl = DefaultStreamAuthorityLease
	}
	return &AuthorityLease{
		watch:    watch,
		watching: watch.Trusted && watch.Poll != nil,
		clk:      clk,
		ttl:      ttl,
	}
}

// Close releases the underlying AuthorityWatch and forces subsequent checks to verify directly.
func (l *AuthorityLease) Close() {
	if l == nil {
		return
	}
	if l.watch.Stop != nil {
		l.watch.Stop()
	}
	l.watch = AuthorityWatch{}
	l.watching = false
	l.until = time.Time{}
}

// Check reuses a live trusted lease when valid; otherwise it invokes verify up to twice
// (retrying once if the watch signals invalidation mid-check and then falling back to direct checks).
// verify may return a non-zero expiry that tightens the lease below ttl.
func (l *AuthorityLease) Check(ctx context.Context, verify func(context.Context) (expiry time.Time, err error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.watching && l.clk.Now().Before(l.until) && !l.watch.Poll() {
		return nil
	}
	for range 2 {
		start := l.clk.Now()
		expiry, err := verify(ctx)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		until := start.Add(l.ttl)
		if !expiry.IsZero() && expiry.Before(until) {
			until = expiry
		}
		if l.watching && l.watch.Poll() {
			// Disconnection and revocation share the invalidation signal: discard this check and
			// fall back to direct verification for this and all subsequent frames.
			l.Close()
			continue
		}
		if !expiry.IsZero() && !l.clk.Now().Before(until) {
			return ErrAuthorityLeaseExpired
		}
		if l.watching && l.clk.Now().Before(until) {
			l.until = until
		}
		return nil
	}
	return ErrAuthorityLeaseExpired
}
