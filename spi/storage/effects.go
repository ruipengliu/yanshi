package storage

import (
	"context"
	"encoding/json"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
)

// ErrProposalDigestConflict is returned when a proposal_id was already committed
// with a different canonical digest.
var ErrProposalDigestConflict error = spi.NewError("proposal_digest_conflict", "storage: proposal_id already committed with another digest", ErrConflict)

// EffectDispatchStage tracks the dispatch lifecycle phase of an effect row.
type EffectDispatchStage string

const (
	EffectPlanned          EffectDispatchStage = "planned"
	EffectAwaitingApproval EffectDispatchStage = "awaiting_approval"
	EffectReady            EffectDispatchStage = "ready"
	EffectDispatchStarted  EffectDispatchStage = "dispatch_started"
)

// EffectOutcomeKnowledge tracks honest knowledge of an external effect's outcome.
type EffectOutcomeKnowledge string

const (
	EffectPending          EffectOutcomeKnowledge = "pending"
	EffectSucceeded        EffectOutcomeKnowledge = "succeeded"
	EffectFailedConfirmed  EffectOutcomeKnowledge = "failed_confirmed"
	EffectUnknown          EffectOutcomeKnowledge = "unknown"
	EffectConflictedReview EffectOutcomeKnowledge = "conflicted_review"
)

// Terminal reports whether the outcome knowledge has reached a terminal state.
func (o EffectOutcomeKnowledge) Terminal() bool {
	return o == EffectSucceeded || o == EffectFailedConfirmed || o == EffectConflictedReview
}

// EffectCancelDisposition tracks the cancellation state of an effect row.
type EffectCancelDisposition string

const (
	EffectCancelNone               EffectCancelDisposition = "none"
	EffectCancelRequested          EffectCancelDisposition = "cancel_requested"
	EffectCancelledBeforeDispatch  EffectCancelDisposition = "cancelled_before_dispatch"
	EffectCancellationAcknowledged EffectCancelDisposition = "cancellation_acknowledged"
)

// Key uniquely identifies an effect within its owning session.
type Key struct {
	SessionID string
	EffectID  string
}

// EffectKey is an alias for Key for external callers importing spi/storage.
type EffectKey = Key

// Effect is the canonical strongly-typed effect ledger row persisted by every
// Yanshi StorageProvider (built-in or third-party).
type Effect struct {
	Key
	ExecID, AdapterID, CapabilityID, CapabilityVersion string
	IdempotencyMode                                    v1.IdempotencyMode
	IdempotencyWindowSeconds                           uint32
	ReconcileMode                                      v1.ReconcileMode
	CancelMode                                         v1.CancelMode
	DispatchStage                                      EffectDispatchStage
	OutcomeKnowledge                                   EffectOutcomeKnowledge
	CancelDisposition                                  EffectCancelDisposition
	ParamsSHA256, ProjectionSHA256, ApprovalProofID    string
	ApprovalProofToken, ApprovalApprover               string
	ApprovalRevocationEpoch                            uint64
	ApprovalConsumed                                   bool
	DeliveryNo, DispatchEpoch                          int64
	Recipient, Resource, CompensationOf                string
	TargetEffectID                                     string
	NextReconcileAt, ReconcileUntil                    time.Time
	LastRetryClaim                                     int64
	ReconcileClaim                                     int64
	ReconcileLeaseUntil                                time.Time
	AcceptsLateEvidence                                bool
	DispatchedAt, UpdatedAt, CreatedAt                 time.Time
	ProposalID                                         string
	ParamsJSON                                         string
	SafetyProjectionProto                              string
	AuthorizationEpoch                                 uint64
	ExecutionProofID                                   string
	ExecutionProofExpiresAt                            time.Time
	ConsumedDeliveryNo                                 int64
	// Raw bytes stored as strings so ledger rows remain directly comparable.
	PreparedCommand, DisplayManifestJCS string
	ResourceVersion                     string
}

// RetryDeadline returns the last instant a keyed retry may execute on the receiver.
func (e Effect) RetryDeadline() time.Time {
	end := e.DispatchedAt.Add(time.Duration(e.IdempotencyWindowSeconds) * time.Second)
	if end.Before(e.ReconcileUntil) {
		return end
	}
	return e.ReconcileUntil
}

// ProposalReceipt records an idempotent proposal receipt committed atomically
// alongside its events and effects.
type ProposalReceipt struct {
	SessionID, ProposalID, ProposalDigest string
	AcceptedSeq                           int64
	ResultJSON                            json.RawMessage
	CreatedAt                             time.Time
}

// EffectReceipt stores verified receiver evidence keyed by receiver_receipt_id.
type EffectReceipt struct {
	DispatchEpoch  int64
	Outcome        EffectOutcomeKnowledge
	Cancel         EffectCancelDisposition
	EvidenceRef    string
	MetadataSHA256 string
}

// PutEffectReceipt inserts a deduplicated evidence receipt under the same row
// lock as EffectBackend.Update. Returning ErrConflict rejects conflicting replays.
type PutEffectReceipt func(receiptID string, receipt EffectReceipt, createdAt time.Time) (inserted bool, err error)

// EffectReconcileStats reports reconciliation queue health metrics.
type EffectReconcileStats struct {
	Pending, Unknown int64
	Oldest           time.Time
}

// SessionChecker reports whether physical ledger rows still exist for a session
// regardless of tombstones (used by deletion-residue verification).
type SessionChecker interface {
	HasSession(ctx context.Context, sessionID string) (bool, error)
}

// EffectBackend is the canonical row-level persistence contract backing Yanshi's
// effect state machine and reconciliation loop across both built-in and external drivers.
type EffectBackend interface {
	ReconcileStats(ctx context.Context) (EffectReconcileStats, error)
	SessionChecker
	Insert(ctx context.Context, row Effect) error
	Get(ctx context.Context, key EffectKey) (Effect, error)
	// GetReceipt returns the stored evidence receipt for receiptID, or (zero, false, nil) when absent.
	GetReceipt(ctx context.Context, key EffectKey, receiptID string) (EffectReceipt, bool, error)
	Update(ctx context.Context, key EffectKey, fn func(*Effect, PutEffectReceipt) error) (Effect, error)
	Claim(ctx context.Context, now, leaseUntil time.Time, limit int) ([]Effect, error)
	// PeekDue reads the earliest due reconcile key (returns ErrNotFound when none).
	PeekDue(ctx context.Context, now time.Time) (EffectKey, time.Time, error)
	DeleteSession(ctx context.Context, sessionID string) error
}

// ProposalStore persists idempotent proposal receipts keyed by (session_id, proposal_id).
type ProposalStore interface {
	SessionChecker
	GetProposalReceipt(ctx context.Context, sessionID, proposalID string) (ProposalReceipt, error)
	PutProposalReceipt(ctx context.Context, receipt ProposalReceipt) (ProposalReceipt, error)
	DeleteSession(ctx context.Context, sessionID string) error
}
