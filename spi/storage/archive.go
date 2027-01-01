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

// ArchiveObjectState identifies the lifecycle state of a tracked cold archive blob.
type ArchiveObjectState string

const (
	ArchiveObjectStaging  ArchiveObjectState = "staging"
	ArchiveObjectActive   ArchiveObjectState = "active"
	ArchiveObjectObsolete ArchiveObjectState = "obsolete"
)

// ArchiveObject describes a persisted cold archive blob tracked for crash-safe
// orphan reclamation and complete physical deletion proof.
type ArchiveObject struct {
	BlobKey   string
	SessionID string
	State     ArchiveObjectState
	ExpiresAt time.Time
	CreatedAt time.Time
	UpdatedAt time.Time
}

// ArchiveObjectStats summarizes tracked cold-archive object counts by state.
type ArchiveObjectStats struct {
	Staging  int64
	Active   int64
	Obsolete int64
}

// ArchiveObjectLedger is an optional extension implemented by ArchiveStore
// backends that persist every cold-archive blob key before upload, transition
// superseded blobs atomically on commit, and support safe background reclamation
// of crashed uploads, lost commit replies, and failed deletes.
type ArchiveObjectLedger interface {
	// StageArchiveObject records blobKey as staging before Blobs.Put while
	// checking session and end-user deletion tombstones under the session lock
	// (returning ErrGone when deleted).
	StageArchiveObject(ctx context.Context, sessionID, blobKey string, now, expiresAt time.Time) error

	// CommitStagedArchiveAndPrune atomically verifies that manifest.BlobKey is still
	// staged for manifest.SessionID (rejecting missing/reclaimed or fenced entries
	// with ErrConflict to prevent ABA races), commits the manifest and snapshot,
	// transitions any prior active blob to obsolete, activates manifest.BlobKey,
	// and prunes hot events with seq < manifest.ArchivedThroughSeq.
	CommitStagedArchiveAndPrune(ctx context.Context, manifest ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error

	// FenceSessionArchiveObjects atomically transitions all tracked archive objects
	// for sessionID to obsolete (preventing any in-flight CommitArchiveAndPrune from
	// activating them) and returns every tracked object for physical deletion.
	// Active objects receive expiresAt <= now; staging objects preserve their lease
	// deadline so concurrent late uploads are re-swept after expiry.
	FenceSessionArchiveObjects(ctx context.Context, sessionID string, now time.Time) ([]ArchiveObject, error)

	// ReclaimableArchiveObjects fences expired staging objects (under each session's
	// lock after verifying they are not active in session_archives) to obsolete and
	// returns up to limit obsolete objects ready for blob deletion (expiresAt <= now).
	ReclaimableArchiveObjects(ctx context.Context, now time.Time, limit int) ([]ArchiveObject, error)

	// CompleteArchiveObjectDelete removes a non-active ledger entry after Blobs.Delete
	// succeeded (or returned NotFound). Must never delete an active manifest entry.
	CompleteArchiveObjectDelete(ctx context.Context, blobKey string) error

	// ArchiveObjectStats reports tracked cold-archive object counts by state.
	ArchiveObjectStats(ctx context.Context) (ArchiveObjectStats, error)
}
