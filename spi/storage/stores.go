package storage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
)

// CoreStores is the single flat store contract exposed by built-in and
// third-party storage backends.
type CoreStores struct {
	// Required for all server roles.
	Log       EventLog
	Queue     WorkQueue
	Deletions DeletionStore
	Effects   EffectBackend
	SessionTx SessionTx
	Index     SessionIndex

	// Optional or required by production mode and role selection.
	Outbox        OutboxStore           // optional; enables transactional outbox streaming
	ArtifactMeta  ArtifactMetaStore     // optional; enables managed artifact metadata and blocking
	Nodes         NodeDirectory         // paired with Inbox for device registration and discovery
	Inbox         NodeInbox             // paired with Nodes for durable invocation delivery
	InputIndex    InputIndexStore       // required in production for idempotent input submission
	Interactions  InteractionIndexStore // required in production for interaction responses
	Snapshots     SnapshotStore         // optional projection cache; EventLog replay is used when nil
	JanitorQueue  WorkQueue             // optional; required when RoleJanitor runs in production
	Archives      ArchiveStore          // optional; enables sealed cold log compaction & hydration
	EventBus      eventbus.Bus          // optional control-plane notification bus associated with this backend
	IsUnavailable func(error) bool      // optional backend-specific transient unavailability classifier
}

// ValidateForRoles checks store availability, not transaction semantics.
// Production requires input and interaction indexes, plus a reclamation queue
// for the janitor role. Device delivery requires both Nodes and Inbox.
// Omit optional stores with a nil interface, never a typed nil.
func (c CoreStores) ValidateForRoles(prod spi.ProductionMode, roles map[spi.Role]bool) error {
	for _, req := range []struct {
		name     string
		store    any
		required bool
	}{
		{"Log", c.Log, true},
		{"SessionTx", c.SessionTx, true},
		{"Effects", c.Effects, true},
		{"Deletions", c.Deletions, true},
		{"Queue", c.Queue, true},
		{"Index", c.Index, true},
		{"JanitorQueue", c.JanitorQueue, bool(prod) && roles[spi.RoleJanitor]},
		{"InputIndex", c.InputIndex, bool(prod)},
		{"Interactions", c.Interactions, bool(prod)},
		{"Nodes", c.Nodes, c.Inbox != nil},
		{"Inbox", c.Inbox, c.Nodes != nil},
		{"Outbox", c.Outbox, false},
		{"ArtifactMeta", c.ArtifactMeta, false},
		{"Snapshots", c.Snapshots, false},
		{"Archives", c.Archives, false},
		{"EventBus", c.EventBus, false},
	} {
		if (req.required || req.store != nil) && missing(req.store) {
			return fmt.Errorf("%w: missing CoreStores.%s", ErrInvalid, req.name)
		}
	}
	return nil
}

func missing(store any) bool {
	v := reflect.ValueOf(store)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}

// EventLog is the read and physical erasure contract for per-session event logs.
// All durable event appends flow through SessionTx.Transact via SessionCommit.
type EventLog interface {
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

// Admission configures optional atomic admission checks on session wakeups
// committed through SessionTx.Transact.
type Admission struct {
	MaxReady         int
	MaxActivePerUser int
	UserTag          UserTag
}

// Enabled reports whether either ready or per-user admission limit is active.
func (a Admission) Enabled() bool {
	return a.MaxReady > 0 || a.MaxActivePerUser > 0
}

// Wake describes the workqueue enqueue paired atomically with a SessionCommit.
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

// SessionView exposes compile-time read-only state bound to the active
// transaction's Scope. Methods omit sessionID/Scope parameters so cross-session
// reads and in-transaction mutations or deletions are unrepresentable.
type SessionView interface {
	Scope() Scope
	LoadProjection(ctx context.Context, includeSnapshot, skipIfDeleted bool) (LogProjection, error)
	SyncProjection(ctx context.Context, afterSeq uint64) (LogProjectionDelta, error)
	ReadEvents(ctx context.Context, after uint64, limit int) ([]*v1.Event, error)
	GetEffect(ctx context.Context, effectID string) (Effect, error)
	GetEffectReceipt(ctx context.Context, effectID, receiptID string) (EffectReceipt, bool, error)
	GetProposalReceipt(ctx context.Context, proposalID string) (ProposalReceipt, error)
	LookupInteraction(ctx context.Context, interactionID string, throughSeq uint64) (InteractionRecord, error)
	// Blocked reports whether the session or owner has an active deletion tombstone.
	// When owner is zero, the transaction's own Scope is verified. When non-zero,
	// owner.SessionID must be empty or equal to Scope().SessionID and both the
	// session and (owner.BusinessLine, owner.EndUser) tombstones are checked.
	Blocked(ctx context.Context, owner Scope) (bool, error)
	// ArchiveSegments returns the session's committed cold-archive segments in
	// ascending order without computing SafeThroughSeq or scanning the object ledger.
	ArchiveSegments(ctx context.Context) ([]ArchiveSegment, error)
	// GetArtifactMeta returns metadata for artifactID owned by this session, or
	// ErrNotFound when absent or belonging to another session.
	GetArtifactMeta(ctx context.Context, artifactID string) (*ArtifactMeta, error)
}

// ProposalCommit atomically writes an idempotent proposal receipt alongside its
// planned effect rows inside a SessionCommit.
type ProposalCommit struct {
	Receipt ProposalReceipt
	Effects []Effect
}

// EffectMutation applies a locked row-level mutation function to a single
// effect within a SessionCommit.
type EffectMutation struct {
	EffectID string
	Apply    func(row *Effect, put PutEffectReceipt) error
}

// SessionCommit is a declarative single-session atomic commit plan returned by
// SessionTx.Transact callbacks. All mutations succeed together or roll back.
type SessionCommit struct {
	// Scope optionally refines the transaction's owner scope (BusinessLine and
	// EndUser) once the session's creation event has been loaded inside Transact.
	// When non-zero, SessionID must match the transaction's SessionID.
	Scope       Scope
	ExpectedSeq uint64
	Events      []*v1.Event
	Outbox      []OutboxEnvelope
	Wake        *Wake
	Proposal    *ProposalCommit
	Effects     []EffectMutation
}

// Empty reports whether the commit plan performs no durable mutations.
func (c SessionCommit) Empty() bool {
	return len(c.Events) == 0 && len(c.Outbox) == 0 && c.Wake == nil && c.Proposal == nil && len(c.Effects) == 0
}

// SessionCommitResult reports the committed log head sequence.
// Backends must serialize and verify deletion tombstones within the same
// atomic boundary as SessionTx.Transact.
type SessionCommitResult struct {
	HeadSeq uint64
}

// SessionTx executes a read-only planning callback against a SessionView and
// atomically commits the returned declarative SessionCommit for one session.
type SessionTx interface {
	Transact(ctx context.Context, scope Scope, fn func(ctx context.Context, view SessionView) (SessionCommit, error)) (SessionCommitResult, error)
}

// SessionTxFunc adapts a function into a SessionTx.
type SessionTxFunc func(ctx context.Context, scope Scope, fn func(ctx context.Context, view SessionView) (SessionCommit, error)) (SessionCommitResult, error)

// Transact invokes f.
func (f SessionTxFunc) Transact(ctx context.Context, scope Scope, fn func(ctx context.Context, view SessionView) (SessionCommit, error)) (SessionCommitResult, error) {
	return f(ctx, scope, fn)
}
