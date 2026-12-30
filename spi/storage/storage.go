// Package storage defines the public storage backend SPI for Yanshi.
//
// Open-source built-in backends (memory, postgres) and private company-cloud
// database drivers (MySQL, TiDB, OceanBase, distributed KV, etc.) implement
// Provider and Backend so the Yanshi server, CLI ops subcommands (migrate,
// outbox rotate-epoch, reshard), readiness probes, and A2A private claim store
// operate without PostgreSQL hardcoding.
//
// External drivers can validate all kernel consistency invariants (single-session
// transactions, event ordering, workqueue leases, deletion tombstones, outbox
// epoch rotation, A2A claims, and shard slot fencing) via spi/storagetest.Run.
package storage

import (
	"context"
	"io"
	"log/slog"
	"time"

	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
)

// Controlled zero-PII storage sentinel errors.
var (
	ErrConflict       = spi.NewError("storage_conflict", "storage: optimistic concurrency conflict", nil)
	ErrGone           = spi.NewError("storage_gone", "storage: resource deleted", nil)
	ErrNotFound       = spi.NewError("storage_not_found", "storage: not found", nil)
	ErrInvalid        = spi.NewError("storage_invalid", "storage: invalid argument", nil)
	ErrEmpty          = spi.NewError("storage_queue_empty", "storage: workqueue empty", nil)
	ErrFull           = spi.NewError("storage_queue_full", "storage: workqueue full", nil)
	ErrLeaseLost      = spi.NewError("storage_lease_lost", "storage: workqueue lease lost", nil)
	ErrSlotFenced     = spi.NewError("storage_slot_fenced", "storage: shard slot fenced", nil)
	ErrUnavailable    = spi.NewError("storage_unavailable", "storage: backend unavailable", nil)
	ErrClaimMissing   = spi.NewError("storage_claim_missing", "storage: active claim required", nil)
	ErrReplayConflict = spi.NewError("storage_replay_conflict", "storage: replay conflict", nil)
	ErrEpoch          = spi.NewError("storage_outbox_epoch_changed", "storage: outbox epoch changed", nil)
	ErrNotReady       = spi.NewError("storage_index_not_ready", "storage: derived index not ready", nil)
	ErrGap            = spi.NewError("storage_index_gap", "storage: non-contiguous derived index backfill", nil)
	ErrUnsupported    = spi.NewError("storage_unsupported", "storage: operation unsupported by backend", nil)
)

// Scope identifies the session and optional end-user/business-line ownership
// barrier verified atomically on writes.
type Scope struct {
	SessionID    string
	EndUser      string
	BusinessLine string
}

// Validate checks that Scope carries at least a SessionID.
func (s Scope) Validate() error {
	if s.SessionID == "" {
		return ErrInvalid
	}
	return nil
}

// OpenOptions provides runtime dependencies when opening or operating on a
// storage backend.
type OpenOptions struct {
	Logger *slog.Logger
	// ShardsConfig holds optional raw routing/shard topology bytes from sources.shards.
	ShardsConfig []byte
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

// ClaimStoreOptions configures opening a private A2A claim store.
type ClaimStoreOptions struct {
	// Target is an optional backend-specific connection URI or identifier
	// (for example YANSHI_A2A_DSN for PostgreSQL).
	Target string
	Logger *slog.Logger
}

// Backend represents an opened storage runtime instance managed by the server.
type Backend interface {
	// Close releases all backend connections and background loops.
	Close() error

	// Health returns the readiness checker exposed on /readyz.
	Health() HealthChecker

	// EventBus returns the control-plane notification bus associated with this backend.
	EventBus() eventbus.Bus

	// ShardCount returns the active shard count (1 for unsharded/memory backends).
	ShardCount() int

	// RoutingDigest returns the active shard routing digest for X-Yanshi-Routing,
	// or empty string if unsharded.
	RoutingDigest() string

	// SwapShards atomically applies updated shard routing bytes (from sources.shards).
	// Unsharded backends return ("", "", nil) as a no-op.
	SwapShards(data []byte) (version string, digest string, err error)

	// IsUnavailable classifies backend-specific transient connection/fencing errors
	// without leaking DSNs or SQL details.
	IsUnavailable(err error) bool

	// CoreStores returns the public domain store contracts used by spi/storagetest
	// and by the server's generic external-driver bridge.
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

	// Reshard returns a Resharder for online slot migration / purge-fenced operations,
	// or ErrUnsupported if the provider does not support slot resharding.
	Reshard(ctx context.Context, cfg spi.RawConfig, opts OpenOptions) (Resharder, error)

	// OpenClaimStore opens an isolated A2A claim store (returning ErrUnsupported if not supported).
	OpenClaimStore(ctx context.Context, cfg spi.RawConfig, opts ClaimStoreOptions) (ClaimStore, error)
}
