package storage

import (
	"context"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ArchiveSegment describes a single immutable sealed cold-archive segment covering [FromSeq..ToSeq].
type ArchiveSegment struct {
	FromSeq   uint64
	ToSeq     uint64
	BlobKey   string
	SHA256    string
	SizeBytes int64
	SealedAt  time.Time
}

// ArchiveManifest describes a session's ordered chain of immutable cold-archive
// segments [1..ArchivedThroughSeq], its current Outbox-safe archivable sequence
// upper bound (SafeThroughSeq), and tracked archive ledger objects for the session.
type ArchiveManifest struct {
	SessionID          string
	ArchivedThroughSeq uint64
	SafeThroughSeq     uint64
	Segments           []ArchiveSegment
	Objects            []ArchiveObject
}

// ArchiveStore persists per-session cold-archive segment manifests, tracks every
// cold blob key before upload for crash-safe orphan reclamation and complete
// physical deletion proof (SealedArchive invariant), and atomically appends new
// immutable cold segments while advancing the hot anchor snapshot and pruning
// hot prefix events within a single session transaction.
// Pruning always retains the single anchor event at the latest archived_through_seq
// so hot-path Load/Sync/Append and zero-downtime upgrades remain seamless.
type ArchiveStore interface {
	// GetSegments returns the session's committed cold-archive segments ordered
	// strictly ascending by FromSeq covering [1..ArchivedThroughSeq]. When the
	// session has no committed cold-archive segments it returns (nil, nil).
	// Implementations must read only committed segment metadata and must never
	// scan the ArchiveObject ledger or compute SafeThroughSeq.
	GetSegments(ctx context.Context, sessionID string) ([]ArchiveSegment, error)

	// GetManifest returns a session's current cold-archive manifest and ledger view.
	// When the session has one or more committed cold-archive segments, it returns
	// (manifest, true, nil) with Segments ordered strictly ascending by FromSeq and
	// contiguously covering [1..ArchivedThroughSeq] without gaps or overlaps.
	// When the session has no committed cold-archive segments yet, it returns
	// (manifest, false, nil) where manifest.SessionID == sessionID,
	// manifest.SafeThroughSeq still accurately reports the highest event sequence
	// that has safely crossed the Outbox transaction watermark for this session,
	// and manifest.Objects reports all currently tracked ledger objects (such as
	// staging or obsolete entries) for this session.
	GetManifest(ctx context.Context, sessionID string) (ArchiveManifest, bool, error)
	DeleteSession(ctx context.Context, sessionID string) error
	HasSession(ctx context.Context, sessionID string) (bool, error)

	// StageArchiveObject records blobKey as staging before Blobs.Put while
	// checking session and end-user deletion tombstones under the session lock
	// (returning ErrGone when deleted).
	StageArchiveObject(ctx context.Context, sessionID, blobKey string, now, expiresAt time.Time) error

	// CommitStagedArchiveAndPrune atomically verifies under the session lock that:
	//  1. the session and its end user are not tombstoned (returning ErrGone);
	//  2. segment.BlobKey is currently in ArchiveObjectStaging for sessionID (returning ErrConflict on missing/reclaimed/fenced entries to prevent ABA races);
	//  3. segment.FromSeq == prevArchivedThroughSeq + 1 and segment.ToSeq >= segment.FromSeq (returning ErrConflict on gaps/overlaps);
	//  4. all events through segment.ToSeq have safely crossed the Outbox transaction watermark (returning ErrNotReady when segment.ToSeq > SafeThroughSeq);
	//  5. anchor events at segment.ToSeq and anchorSnapshot.Seq exist in the hot log (with anchorSnapshot.Seq >= segment.ToSeq).
	// It then advances the hot snapshot (when existing seq <= anchorSnapshot.Seq), appends segment to the active manifest,
	// activates segment.BlobKey while keeping prior active segments active, and prunes hot events with seq < segment.ToSeq.
	CommitStagedArchiveAndPrune(ctx context.Context, sessionID string, segment ArchiveSegment, anchorSnapshot *v1.SessionSnapshot) error

	// FenceSessionArchiveObjects atomically transitions all tracked active and staging
	// archive objects for sessionID to obsolete (preventing any in-flight
	// CommitStagedArchiveAndPrune from activating them) and returns every tracked
	// object for physical deletion. Active objects receive expiresAt <= now; staging
	// objects preserve their lease deadline so concurrent late uploads are re-swept
	// after expiry.
	FenceSessionArchiveObjects(ctx context.Context, sessionID string, now time.Time) ([]ArchiveObject, error)

	// ReclaimableArchiveObjects fences expired staging objects (under each session's
	// lock after verifying they are not referenced by any active segment in
	// session_archives) to obsolete and returns up to limit obsolete objects ready
	// for blob deletion (expiresAt <= now).
	ReclaimableArchiveObjects(ctx context.Context, now time.Time, limit int) ([]ArchiveObject, error)

	// CompleteArchiveObjectDelete removes a non-active ledger entry after Blobs.Delete
	// succeeded (or returned NotFound). Must never delete an active manifest entry.
	CompleteArchiveObjectDelete(ctx context.Context, blobKey string) error

	// ArchiveObjectStats reports tracked cold-archive object counts by state.
	ArchiveObjectStats(ctx context.Context) (ArchiveObjectStats, error)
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
