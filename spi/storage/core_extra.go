package storage

import (
	"context"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// SessionRecord is the core lifecycle index entry for a single session.
type SessionRecord struct {
	ID             string
	BusinessLine   string
	EndUser        string
	TargetID       string
	CreatedAt      time.Time
	LastInputAt    time.Time
	ClosedAt       time.Time
	DeleteAt       time.Time
	NextDue        time.Time
	HiddenFromList bool
}

// AgentFilter matches a single TargetID (Only) or excludes a set of TargetIDs (Except).
type AgentFilter struct {
	Only   string
	Except []string
}

// SessionIndex persists session discovery, ownership lookup, and retention metadata.
type SessionIndex interface {
	Put(ctx context.Context, s SessionRecord) (inserted bool, err error)
	Touch(ctx context.Context, endUser, id string, at time.Time) error
	SetNextDue(ctx context.Context, endUser, id string, at time.Time) error
	ScheduledAfter(ctx context.Context, businessLine, afterID string, limit int) ([]string, error)
	MarkClosed(ctx context.Context, endUser, id string, at time.Time) error
	Get(ctx context.Context, endUser, id string) (SessionRecord, error)
	LookupSession(ctx context.Context, id string) (SessionRecord, error)
	List(ctx context.Context, businessLine, endUser, cursor string, limit int) (page []SessionRecord, next string, err error)
	ListStable(ctx context.Context, businessLine, endUser, cursor string, limit int) (page []SessionRecord, next string, err error)
	ListStableVisible(ctx context.Context, businessLine, endUser, cursor string, limit int) (page []SessionRecord, next string, err error)
	IDsOf(ctx context.Context, businessLine, endUser string) ([]string, error)
	IdleBefore(ctx context.Context, businessLine string, filter AgentFilter, before time.Time, limit int) ([]string, error)
	ClosedBefore(ctx context.Context, businessLine string, filter AgentFilter, before time.Time, limit int) ([]string, error)
	DueBefore(ctx context.Context, businessLine string, before time.Time, limit int) ([]string, error)
	Delete(ctx context.Context, endUser, id string) error
}

// ArtifactMeta records immutable metadata and purge state for a session artifact.
type ArtifactMeta struct {
	ID         string
	SessionID  string
	Name       string
	MimeType   string
	Size       int64
	SHA256     string
	CreatedAt  time.Time
	BlockedAt  time.Time
	PurgeState string
}

// ArtifactMetaStore persists artifact metadata and session read-blocking state.
type ArtifactMetaStore interface {
	Create(ctx context.Context, m ArtifactMeta) error
	Get(ctx context.Context, sessionID, id string) (ArtifactMeta, error)
	Lookup(ctx context.Context, id string) (ArtifactMeta, error)
	List(ctx context.Context, sessionID string) ([]ArtifactMeta, error)
	BlockSession(ctx context.Context, sessionID string, at time.Time) error
	Delete(ctx context.Context, sessionID, id string) error
}

// SnapshotStore persists optional session projection snapshot caches (never a source of truth).
type SnapshotStore interface {
	Get(ctx context.Context, sessionID string) (*v2.SessionSnapshot, error)
	Put(ctx context.Context, snap *v2.SessionSnapshot) error
	Delete(ctx context.Context, sessionID string) error
}

// InputAcceptance records an idempotent input_id acceptance derived from the EventLog.
type InputAcceptance struct {
	SessionID      string
	InputID        string
	EventID        string
	ExecID         string
	Kind           string
	AnsweredCallID string
	AcceptedSeq    uint64
	CausalRootSeq  uint64
	CreatedAt      time.Time
}

// InputIndexState tracks the derived input acceptance watermark for a session.
type InputIndexState struct {
	IndexedThroughSeq uint64
	CurrentExecID     string
	CurrentExecSeq    uint64
	UpdatedAt         time.Time
}

// InputIndexStore persists the derived per-session input_id index.
type InputIndexStore interface {
	IndexAppend(ctx context.Context, sid string, expectedSeq uint64, events []*v2.Event) error
	Lookup(ctx context.Context, sid, inputID string, throughSeq uint64) ([]InputAcceptance, error)
	State(ctx context.Context, sid string) (InputIndexState, error)
	BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error
	DeleteSession(ctx context.Context, sid string) error
	HasSession(ctx context.Context, sid string) (bool, error)
}

// InteractionRecord holds the derived lifecycle positions of a v2 interaction.
type InteractionRecord struct {
	ID             string
	ExecID         string
	Kind           string
	SourceExecID   string
	Version        uint64
	ResponderScope []string
	Deadline       time.Time
	OpenedSeq      uint64
	RespondedSeq   uint64
	InvalidatedSeq uint64
	ResponseID     string
	ResponseDigest string
}

// InteractionIndexStore persists the derived per-session human-in-the-loop interaction index.
type InteractionIndexStore interface {
	Lookup(ctx context.Context, sid, id string, through uint64) (InteractionRecord, error)
	Watermark(ctx context.Context, sid string) (uint64, error)
	IndexAppend(ctx context.Context, sid string, after uint64, events []*v2.Event) error
	BackfillPage(ctx context.Context, sid string, after uint64, events []*v2.Event) error
	DeleteSession(ctx context.Context, sid string) error
	HasSession(ctx context.Context, sid string) (bool, error)
}

// SessionTombstone records a durable session deletion tombstone (no EndUser PII).
type SessionTombstone struct {
	SessionID    string
	BusinessLine string
	Reason       string
	RequestID    string
	RequestedAt  time.Time
	CompletedAt  time.Time
}

// DeletionRequest tracks progress of an end-user deletion request.
type DeletionRequest struct {
	ID           string
	BusinessLine string
	CreatedAt    time.Time
	Sessions     int
	Completed    int
}

// EndUserTombstone records an active or grace-period end-user erasure barrier.
type EndUserTombstone struct {
	BusinessLine string
	EndUser      string
	RequestID    string
	RequestedAt  time.Time
	Sealed       bool
	Sessions     []string
	Revision     int64
	CompletedAt  time.Time
	ExpiresAt    time.Time
}

// DeletionLifecycle is the full durable deletion and end-user erasure barrier contract
// implemented alongside DeletionStore. Production backends running the janitor role
// must implement DeletionLifecycle so deletion coordination never falls back to memory.
type DeletionLifecycle interface {
	DeletionStore
	ConfirmCreationReplay(ctx context.Context, sessionID string) error
	WithdrawCreation(ctx context.Context, t SessionTombstone) (bool, error)
	MarkTombstone(ctx context.Context, t SessionTombstone) (bool, error)
	GetTombstone(ctx context.Context, sessionID string) (SessionTombstone, error)
	CompleteDeletion(ctx context.Context, sessionID string, at time.Time) error
	PendingDeletions(ctx context.Context, limit int) ([]string, error)
	CreateDeletionRequest(ctx context.Context, r DeletionRequest) error
	GetDeletionRequest(ctx context.Context, id string) (DeletionRequest, error)
	MarkEndUser(ctx context.Context, b EndUserTombstone) (EndUserTombstone, error)
	GetEndUser(ctx context.Context, businessLine, endUser string) (EndUserTombstone, error)
	AddEndUserSessions(ctx context.Context, b EndUserTombstone, sids []string) error
	SealEndUser(ctx context.Context, b EndUserTombstone) error
	PendingEndUsers(ctx context.Context, limit int) ([]EndUserTombstone, error)
	CompleteEndUser(ctx context.Context, b EndUserTombstone, at, expires time.Time) error
	PruneEndUsers(ctx context.Context, now time.Time, limit int, cleanup func(context.Context, string, string) error) error
}

// EffectBlob stores an opaque serialized effect ledger row and its deduplicated
// evidence receipts keyed by receiver receipt ID.
type EffectBlob struct {
	SessionID           string
	EffectID            string
	Outcome             string
	NextReconcileAt     time.Time
	ReconcileLeaseUntil time.Time
	StateJSON           []byte
	Receipts            map[string][]byte
}

// EffectLedgerStats reports reconciliation queue health metrics.
type EffectLedgerStats struct {
	Pending int
	Unknown int
}

// EffectLedgerStore is the atomic row-level persistence contract backing Yanshi's
// effect state machine and reconciliation loop without silent memory fallback.
type EffectLedgerStore interface {
	EffectStore
	InsertEffectBlob(ctx context.Context, row EffectBlob) error
	GetEffectBlob(ctx context.Context, sessionID, effectID string) (EffectBlob, error)
	UpdateEffectBlob(ctx context.Context, sessionID, effectID string, fn func(*EffectBlob) error) (EffectBlob, error)
	ClaimDueEffects(ctx context.Context, now, leaseUntil time.Time, limit int) ([]EffectBlob, error)
	ReconcileStats(ctx context.Context) (EffectLedgerStats, error)
	HasEffectSession(ctx context.Context, sessionID string) (bool, error)
	HasProposalSession(ctx context.Context, sessionID string) (bool, error)
}

// OutboxStats reports outbox retention and safe-watermark lag metrics.
type OutboxStats struct {
	WatermarkLag      uint64
	OldestTransaction time.Duration
	Rows              int64
	Bytes             int64
}

// OutboxMaintainer is an optional extension on OutboxStore for janitor maintenance
// and metrics collection.
type OutboxMaintainer interface {
	Maintain(ctx context.Context, now time.Time, batch int) error
	Stats(ctx context.Context) (OutboxStats, error)
}
