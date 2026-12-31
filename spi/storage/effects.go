package storage

import (
	"context"
	"time"
)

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

// EffectStore manages effect state transitions and proposal receipts for external storage drivers.
type EffectStore interface {
	CreateEffect(ctx context.Context, rec EffectRecord) error
	GetEffect(ctx context.Context, sessionID, effectID string) (EffectRecord, error)
	UpdateEffectStage(ctx context.Context, sessionID, effectID, stage string) error
	RecordProposal(ctx context.Context, rec ProposalRecord) error
	GetProposal(ctx context.Context, sessionID, proposalID string) (ProposalRecord, error)
	DeleteSession(ctx context.Context, sessionID string) error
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
