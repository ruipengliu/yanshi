package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// CoreStores retains the flat provider API. Its five group methods return
// copies of the same store handles, without opening new connections or
// creating independent transaction boundaries. See ValidateForRoles.
type CoreStores struct {
	// Required for all server roles.
	Log          EventLog
	Waking       WakingLog
	Queue        WorkQueue
	Deletions    DeletionStore
	Outbox       OutboxStore
	Effects      EffectBackend
	Proposals    ProposalStore
	SessionTx    SessionTxManager
	Index        SessionIndex
	ArtifactMeta ArtifactMetaStore

	// Optional or required by production mode and role selection.
	Nodes        NodeDirectory         // paired with Inbox for device registration and discovery
	Inbox        NodeInbox             // paired with Nodes for durable invocation delivery
	InputIndex   InputIndexStore       // required in production for idempotent input submission
	Interactions InteractionIndexStore // required in production for interaction responses
	Snapshots    SnapshotStore         // optional projection cache; EventLog replay is used when nil
	JanitorQueue WorkQueue             // optional; required when RoleJanitor runs in production
	Archives     ArchiveStore          // optional; enables sealed cold log compaction & hydration
}

// DeletionGuard is optionally implemented by an EventLog or metadata store that
// checks or serializes against deletion tombstones within the same storage boundary.
type DeletionGuard interface {
	CoversDeletions(TombstoneReader) bool
}

// EventLog is the append-only per-session event log contract.
type EventLog interface {
	// Append atomically appends non-empty events and derived outbox envelopes
	// only if the session's current head seq equals expectedSeq and no deletion
	// tombstone exists for the session or scope.EndUser.
	// Implementations set session_id and monotonic seq on events and return the new head.
	Append(ctx context.Context, scope Scope, expectedSeq uint64, envelopes []OutboxEnvelope, events ...*v1.Event) (uint64, error)

	// Read returns events with seq > after in ascending order (limit <= 0 means unbounded).
	Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v1.Event, error)

	// Wait blocks until head seq > after or ctx ends, returning the current head seq.
	Wait(ctx context.Context, sessionID string, after uint64) (uint64, error)

	// Delete physically erases all events for a session after a deletion tombstone exists.
	Delete(ctx context.Context, sessionID string) error
}

// Priority classifies workqueue scheduling order (higher value claimed first).
type Priority int16

const (
	PriorityBackground  Priority = 0
	PriorityResumed     Priority = 1
	PriorityInteractive Priority = 2
)

// String returns the controlled metric label name for Priority.
func (p Priority) String() string {
	switch p {
	case PriorityBackground:
		return "background"
	case PriorityResumed:
		return "resumed"
	case PriorityInteractive:
		return "interactive"
	default:
		return fmt.Sprint(int16(p))
	}
}

// WorkClass identifies the business line and scheduling priority of queued work.
type WorkClass struct {
	BusinessLine string
	Priority     Priority
}

// UserTag is an opaque 32-byte hashed user identifier used for per-user admission accounting.
type UserTag [32]byte

// Bytes returns nil for the zero UserTag (SQL NULL) and a 32-byte slice otherwise.
func (t UserTag) Bytes() []byte {
	if t == (UserTag{}) {
		return nil
	}
	return t[:]
}

// Admission configures optional atomic admission checks on WakingLog.AppendAndEnqueue.
type Admission struct {
	MaxReady         int
	MaxActivePerUser int
	UserTag          UserTag
}

// Enabled reports whether either ready or per-user admission limit is active.
func (a Admission) Enabled() bool {
	return a.MaxReady > 0 || a.MaxActivePerUser > 0
}

// Wake describes the workqueue enqueue paired atomically with an event append.
type Wake struct {
	Class WorkClass
	Admission
}

// Validate checks that admission limits and UserTag are consistent.
func (w Wake) Validate() error {
	if w.MaxReady < 0 || w.MaxActivePerUser < 0 {
		return errors.New("workqueue: invalid admission limit")
	}
	if (w.MaxActivePerUser > 0) != (w.UserTag != (UserTag{})) {
		return errors.New("workqueue: user limit and tag must be set together")
	}
	return nil
}

// WakingLog atomically appends events and enqueues the session into WorkQueue
// within a single transaction.
type WakingLog interface {
	AppendAndEnqueue(ctx context.Context, scope Scope, expectedSeq uint64, wake Wake, envelopes []OutboxEnvelope, events ...*v1.Event) (uint64, error)
}

// WorkPool filters which WorkClass entries a worker claims.
type WorkPool struct {
	SessionID     string
	BusinessLines []string
	MinPriority   Priority
}

// Admits reports whether class c belongs to this pool.
func (p WorkPool) Admits(c WorkClass) bool {
	return c.Priority >= p.MinPriority && (len(p.BusinessLines) == 0 || slices.Contains(p.BusinessLines, c.BusinessLine))
}

// WorkLease represents an exclusive time-bounded worker lease on a session.
type WorkLease struct {
	SessionID      string
	Class          WorkClass
	Holder         string
	Token          uint64
	Expires        time.Time
	Waited         time.Duration
	HandledThrough uint64
}

// WorkDepth reports queue backlog metrics for a single WorkClass.
type WorkDepth struct {
	Class      WorkClass
	Ready      int
	OldestWait time.Duration
}

// WorkQueue defines the lease-based session dispatch queue contract.
type WorkQueue interface {
	Remove(ctx context.Context, sessionID string) error
	Enqueue(ctx context.Context, sessionID string, class WorkClass) error
	Claim(ctx context.Context, holder string, ttl time.Duration, pool WorkPool) (*WorkLease, error)
	Renew(ctx context.Context, lease *WorkLease, ttl time.Duration) error
	Park(ctx context.Context, lease *WorkLease, until time.Time) error
	Release(ctx context.Context, lease *WorkLease, done bool) error
	Depths(ctx context.Context) ([]WorkDepth, error)
}

// TxStores exposes the stores bound to an active single-session atomic transaction.
//
// Portable SessionTxManager subset:
//   - Scoped to a single session (scope.SessionID; paired BusinessLine/EndUser when set).
//   - Callbacks run synchronously without nested transactions; all TxStores handles and the
//     transaction context become invalid as soon as RunSessionTx returns.
//   - At most one Log.Append or Waking.AppendAndEnqueue may be issued at callback end;
//     Effects and Proposals provide read-your-own-writes inside the callback, while staged
//     Log backends only expose appended events after commit succeeds.
//   - Deletions is read-only inside a transaction and Log.Delete is forbidden; non-atomic
//     mutations must fail before modifying state.
//   - Returning an error or panicking atomically rolls back all in-transaction mutations
//     (Effects, Proposals, Interactions, staged Log/Outbox/WorkQueue).
type TxStores struct {
	Log           EventLog
	Waking        WakingLog
	Effects       EffectBackend
	Proposals     ProposalStore
	Deletions     TombstoneReader
	Interactions  InteractionIndexStore
	DeletionGuard DeletionGuard
}

// SessionTxManager serializes concurrent execution commits for the same session,
// checks session and end-user deletion tombstones before commit, and guarantees
// atomic rollback on error or panic.
type SessionTxManager interface {
	RunSessionTx(ctx context.Context, scope Scope, fn func(ctx context.Context, tx TxStores) error) error
}
