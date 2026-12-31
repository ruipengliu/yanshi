package outbox

import (
	"context"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// PartitionKey isolates single-DB recovery rounds from sharded rounds sharing the same handle.
type PartitionKey struct {
	Handle string
	Single bool
}

type Phase string

const (
	Scan    Phase = "scan"
	Confirm Phase = "confirm"
	Follow  Phase = "follow"
)

// Checkpoint is persisted per partition. An empty Phase requests a new safe starting point.
type Checkpoint struct {
	Revision uint64
	Round    uint64
	Phase    Phase
	Head     string
	Cursor   string

	Owner         string
	OwnerCursor   string
	SessionCursor string
	Pending       []string
	NextSession   string
	KnownCursor   string
	SnapshotSeq   uint64
}

type SessionCheckpoint struct {
	ThroughSeq       uint64
	SingleSeenRound  uint64
	SingleSeenHandle string
	Gone             bool
}

// Accounts enumerates the application account directory in immutable key order,
// including deleted accounts that still require recovery.
// NextAccount returns the next account strictly greater than after, or empty when complete.
type Accounts interface {
	NextAccount(ctx context.Context, after string) (string, error)
}

// CheckpointStore serves one business line, filter set, and subscriber.
// Known sessions and envelope deduplication keys are shared across partitions.
// KnownSession returns the next known session strictly greater than after, or empty when complete.
// Update verifies the revision inside a serializable transaction, invokes apply, and commits.
// Because the SDK reloads after failure, Update may return an error when commit outcome is ambiguous.
// A store may retry apply after a rollback. All business writes must stay in that transaction.
// Load and Session return zero values for a missing entry and never expose mutable references.
type CheckpointStore interface {
	Partitions(context.Context) ([]PartitionKey, error)
	Load(context.Context, PartitionKey) (Checkpoint, error)
	Session(context.Context, string) (SessionCheckpoint, error)
	KnownSession(ctx context.Context, after string) (string, error)
	Update(ctx context.Context, key PartitionKey, revision uint64, apply func(Tx) error) error
}

// Tx stages business changes and subscription progress together. Each attempt gets
// independent copies of envelopes, facts and the pending session list.
type Tx interface {
	Save(Checkpoint) error
	Session(sessionID string) (SessionCheckpoint, error)
	SaveSession(sessionID string, state SessionCheckpoint) error
	// ClaimEnvelope returns true the first time a stable envelope ID is seen.
	// Uniqueness commits atomically with ApplyEnvelope and Save.
	ClaimEnvelope(envelopeID string) (bool, error)
	ApplyEnvelope(*v1.OutboxEnvelope) error
	ApplyFacts(sessionID string, facts []*v1.Event) error
	// ConfirmDeletion requires explicit deletion evidence for this session.
	// A missing directory entry or an unconfirmed 404 is insufficient.
	ConfirmDeletion(sessionID string) error
}
