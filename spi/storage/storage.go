// Package storage defines the single public storage algebra for Yanshi.
//
// Both built-in reference backends (memory, postgres) and third-party database
// drivers implement Provider and Backend directly against these primitives;
// internal/kernel/* consumes them via zero-cost Go type aliases without
// intermediate translation bridges.
//
// External drivers can validate all kernel consistency invariants (single-session
// transactions, event ordering, workqueue leases, deletion tombstones, and outbox
// epoch rotation) via spi/storagetest.Run.
package storage

import (
	"context"
	"io"
	"log/slog"
	"time"

	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
)

// Controlled zero-PII storage sentinel errors shared across spi/storage and internal/kernel/*.
var (
	ErrConflict    error = spi.NewError("storage_conflict", "storage: optimistic concurrency conflict", nil)
	ErrGone        error = spi.NewError("session_gone", "storage: resource deleted", nil)
	ErrNotFound    error = spi.NewError("storage_not_found", "storage: not found", nil)
	ErrInvalid     error = spi.NewError("storage_invalid", "storage: invalid argument", nil)
	ErrInvalidPage error = spi.NewError("eventlog_invalid_page", "storage: inconsistent event page", nil)
	ErrEmpty       error = spi.NewError("workqueue_empty", "storage: workqueue empty", nil)
	ErrFull        error = spi.NewError("workqueue_full", "storage: workqueue full", nil)
	ErrLeaseLost   error = spi.NewError("workqueue_lease_lost", "storage: workqueue lease lost", nil)
	ErrUnavailable error = spi.NewError("storage_unavailable", "storage: backend unavailable", nil)
	ErrEpoch       error = spi.NewError("outbox_epoch_changed", "", nil)
	ErrCursor      error = spi.NewError("outbox_invalid_cursor", "", nil)
	ErrScope       error = spi.NewError("outbox_cursor_scope_mismatch", "", nil)
	ErrFilter      error = spi.NewError("outbox_filter_changed", "", nil)
	ErrExpired     error = spi.NewError("outbox_cursor_expired", "", nil)
	ErrNotReady    error = spi.NewError("storage_index_not_ready", "storage: derived index not ready", nil)
	ErrGap         error = spi.NewError("storage_index_gap", "storage: non-contiguous derived index backfill", nil)
	ErrUnsupported error = spi.NewError("storage_unsupported", "storage: operation unsupported by backend", nil)
)

// Scope identifies the session and optional end-user/business-line ownership
// barrier verified atomically on writes.
type Scope struct {
	SessionID    string
	EndUser      string
	BusinessLine string
}

// Validate checks that Scope carries a SessionID and pairs BusinessLine with EndUser.
func (s Scope) Validate() error {
	if s.SessionID == "" || (s.BusinessLine == "") != (s.EndUser == "") {
		return ErrInvalid
	}
	return nil
}

// OpenOptions provides runtime dependencies when opening or operating on a
// storage backend.
type OpenOptions struct {
	Logger *slog.Logger
	// Now returns the current clock time; defaults to time.Now when nil.
	Now func() time.Time
	// EventBus optionally supplies a pre-configured control-plane EventBus.
	EventBus eventbus.Bus
}

// NowTime returns opts.Now() or time.Now() if unset.
func (o OpenOptions) NowTime() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

// Backend represents an opened storage runtime instance managed by the server.
type Backend interface {
	// Close releases all backend connections and background loops.
	Close() error

	// Health returns the readiness checker exposed on /readyz.
	Health() HealthChecker

	// EventBus returns the control-plane notification bus associated with this backend.
	EventBus() eventbus.Bus

	// IsUnavailable classifies backend-specific transient connection errors
	// without leaking DSNs or SQL details.
	IsUnavailable(err error) bool

	// CoreStores returns the canonical store contracts consumed directly by the
	// kernel and validated by spi/storagetest.
	CoreStores() CoreStores
}

// Provider is the pluggable storage strategy contract registered in server.Registry.
type Provider interface {
	// Open establishes connections and returns an operational Backend.
	Open(ctx context.Context, cfg spi.RawConfig, opts OpenOptions) (Backend, error)

	// Migrate applies pending schema migrations and writes human-readable progress to out.
	Migrate(ctx context.Context, cfg spi.RawConfig, opts OpenOptions, out io.Writer) error

	// RotateOutboxEpoch rotates the outbox stream epoch after PITR recovery.
	RotateOutboxEpoch(ctx context.Context, cfg spi.RawConfig, opts OpenOptions, out io.Writer) error
}
