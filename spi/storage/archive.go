package storage

import (
	"context"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ArchiveManifest describes the metadata of a session's sealed cold-archive prefix.
type ArchiveManifest struct {
	SessionID          string
	ArchivedThroughSeq uint64
	BlobKey            string
	SHA256             string
	SizeBytes          int64
	SealedAt           time.Time
}

// ArchiveStore persists per-session cold-archive manifests and atomically commits
// the sealed snapshot, updates the manifest, and prunes hot prefix events within a
// single session transaction.
// Pruning always retains the single anchor event at archived_through_seq so hot-path
// Load/Sync/Append and zero-downtime upgrades remain seamless.
type ArchiveStore interface {
	GetManifest(ctx context.Context, sessionID string) (ArchiveManifest, bool, error)
	CommitArchiveAndPrune(ctx context.Context, manifest ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error
	DeleteSession(ctx context.Context, sessionID string) error
	HasSession(ctx context.Context, sessionID string) (bool, error)
}
