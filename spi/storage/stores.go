package storage

import (
	"context"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// CoreStores aggregates the public transactional and coordination store contracts
// implemented by every Yanshi StorageProvider. Built-in drivers (memory, postgres)
// and third-party non-PG drivers both expose CoreStores for conformance verification
// via spi/storagetest and for zero-fallback server assembly.
type CoreStores struct {
	// Required durable core ledger and coordination stores:
	Log          EventLog
	Waking       WakingLog
	Queue        WorkQueue
	Deletions    DeletionStore
	Outbox       OutboxStore
	Effects      EffectStore
	SessionTx    SessionTxManager
	Index        SessionIndex
	ArtifactMeta ArtifactMetaStore

	// Optional derived indexes, caches, role queues, and sharding/adapter extensions:
	InputIndex   InputIndexStore       // optional; enables durable GET /v2/sessions/{id}/inputs
	Interactions InteractionIndexStore // optional; enables durable interaction response indexing
	Snapshots    SnapshotStore         // optional projection cache; EventLog replay is used when nil
	JanitorQueue WorkQueue             // optional; required when RoleJanitor runs in production
	SandboxQueue WorkQueue             // optional; required when RoleSandbox runs with an active provider
	ShardFence   ShardFencer           // optional; required when Capabilities.SupportsSharding == true
	Claims       ClaimStore            // optional; used when provider backs A2A claims
}

// OutboxEnvelope is the public metadata-only outbox envelope committed atomically
// with EventLog writes or session deletions.
type OutboxEnvelope struct {
	EnvelopeID        string
	BusinessLine      string
	EndUser           string
	SessionID         string
	Seq               uint64
	Kind              string
	ExecID            string
	CallID            string
	TargetID          string
	TargetVersion     string
	Reason            string
	DeletionRequestID string
	ProposalID        string
	EffectID          string
}

// OutboxPage is a batch of safe-watermark outbox rows and the opaque next cursor.
type OutboxPage struct {
	Events     []OutboxEnvelope
	NextCursor string
}

// EventLog is the append-only per-session event log contract.
type EventLog interface {
	// Append atomically appends non-empty events and derived outbox envelopes
	// only if the session's current head seq equals expectedSeq and no deletion
	// tombstone exists for the session or scope.EndUser.
	// Implementations set session_id and monotonic seq on events and return the new head.
	Append(ctx context.Context, scope Scope, expectedSeq uint64, envelopes []OutboxEnvelope, events ...*v2.Event) (uint64, error)

	// Read returns events with seq > after in ascending order (limit <= 0 means unbounded).
	Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v2.Event, error)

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

// WorkClass identifies the business line and scheduling priority of queued work.
type WorkClass struct {
	BusinessLine string
	Priority     Priority
}

// UserTag is an opaque 32-byte hashed user identifier used for per-user admission accounting.
type UserTag [32]byte

// Admission configures optional atomic admission checks on WakingLog.AppendAndEnqueue.
type Admission struct {
	MaxReady         int
	MaxActivePerUser int
	UserTag          UserTag
}

// Wake describes the workqueue enqueue paired atomically with an event append.
type Wake struct {
	Class     WorkClass
	Admission Admission
}

// WakingLog atomically appends events and enqueues the session into WorkQueue
// within a single transaction.
type WakingLog interface {
	AppendAndEnqueue(ctx context.Context, scope Scope, expectedSeq uint64, wake Wake, envelopes []OutboxEnvelope, events ...*v2.Event) (uint64, error)
}

// WorkPool filters which WorkClass entries a worker claims.
type WorkPool struct {
	SessionID     string
	BusinessLines []string
	MinPriority   Priority
}

// WorkLease represents an exclusive time-bounded worker lease on a session.
type WorkLease struct {
	Shard          int
	Sharded        bool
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
	Enqueue(ctx context.Context, sessionID string, class WorkClass) error
	Claim(ctx context.Context, holder string, ttl time.Duration, pool WorkPool) (*WorkLease, error)
	Renew(ctx context.Context, lease *WorkLease, ttl time.Duration) error
	Park(ctx context.Context, lease *WorkLease, until time.Time) error
	Release(ctx context.Context, lease *WorkLease, done bool) error
	Remove(ctx context.Context, sessionID string) error
	Depths(ctx context.Context) ([]WorkDepth, error)
}

// DeletionStore records durable deletion tombstones that immediately block new
// writes to erased sessions and end users (EventLogTombstone invariant).
type DeletionStore interface {
	MarkDeleted(ctx context.Context, sessionID, businessLine, reason, requestID string) error
	Deleted(ctx context.Context, sessionID string) (bool, error)
	MarkEndUserDeleted(ctx context.Context, businessLine, endUser, reason, requestID string) error
	EndUserDeleted(ctx context.Context, businessLine, endUser string) (bool, error)
}

// OutboxStore provides transactional outbox listing, safe-watermark cursor reading,
// epoch rotation, and session cleanup (OutboxWatermark invariant).
type OutboxStore interface {
	List(ctx context.Context, businessLine string) ([]OutboxEnvelope, error)
	Read(ctx context.Context, businessLine, afterCursor string, kinds []string, limit int) (OutboxPage, error)
	RotateEpoch(ctx context.Context) error
	DeleteSession(ctx context.Context, sessionID string) error
}

// EffectRecord is the public core effect state tracked across atomic execution commits.
type EffectRecord struct {
	SessionID         string
	EffectID          string
	ExecID            string
	AdapterID         string
	CapabilityID      string
	CapabilityVersion string
	Recipient         string
	Resource          string
	DispatchStage     string
	ParamsSHA256      string
	ProjectionSHA256  string
	ReconcileUntil    time.Time
	PayloadJSON       string
}

// ProposalRecord records an idempotent proposal receipt committed alongside an effect/event.
type ProposalRecord struct {
	SessionID      string
	ProposalID     string
	ProposalDigest string
	AcceptedSeq    int64
	ResultJSON     []byte
}

// EffectStore manages effect state transitions and proposal receipts.
type EffectStore interface {
	CreateEffect(ctx context.Context, rec EffectRecord) error
	GetEffect(ctx context.Context, sessionID, effectID string) (EffectRecord, error)
	UpdateEffectStage(ctx context.Context, sessionID, effectID, stage string) error
	RecordProposal(ctx context.Context, rec ProposalRecord) error
	GetProposal(ctx context.Context, sessionID, proposalID string) (ProposalRecord, error)
	DeleteSession(ctx context.Context, sessionID string) error
}

// TxStores exposes the stores bound to an active single-session atomic transaction.
type TxStores struct {
	Log       EventLog
	Waking    WakingLog
	Effects   EffectStore
	Deletions DeletionStore
}

// SessionTxManager serializes concurrent execution commits for the same session,
// checks deletion tombstones before commit, and guarantees atomic rollback on error.
type SessionTxManager interface {
	RunSessionTx(ctx context.Context, scope Scope, fn func(ctx context.Context, tx TxStores) error) error
}

// ShardFencer is an optional contract implemented by sharded backends to verify
// slot ownership fencing during resharding (SlotReshardFence invariant).
type ShardFencer interface {
	FenceSlot(ctx context.Context, slot int) error
	UnfenceSlot(ctx context.Context, slot int) error
	SlotForSession(sessionID string) int
}

// Claim represents a private A2A dispatch claim tying a JTI to an EffectID and
// an optional remote task ID until ExpiresAt.
type Claim struct {
	JTI          string
	EffectID     string
	RemoteTaskID string
	ExpiresAt    time.Time
}

// ClaimStore is the isolated private persistence contract for A2A adapters.
type ClaimStore interface {
	Claim(ctx context.Context, c Claim) (prior Claim, duplicate bool, err error)
	Get(ctx context.Context, effectID string, now time.Time) (Claim, error)
	BindTask(ctx context.Context, effectID, taskID string, now time.Time) error
	Prune(ctx context.Context, now time.Time) error
	Close() error
}
