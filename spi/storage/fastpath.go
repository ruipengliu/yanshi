package storage

import (
	"context"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// Visibility reports deletion visibility established within a single storage
// read. Live carries only the identity verified by the same storage boundary;
// callers must compare it against the replayed session owner.
type Visibility struct {
	Deleted bool
	Live    Scope
}

// LogProjection holds a snapshot cache entry, trailing events, and visibility
// loaded in a single round-trip by a ProjectionLoader backend.
type LogProjection struct {
	Snapshot *v1.SessionSnapshot
	Events   []*v1.Event
	Visibility
}

// LogProjectionDelta separates an in-process projection anchor from the persisted
// snapshot watermark for single-RTT incremental synchronization.
type LogProjectionDelta struct {
	Events      []*v1.Event
	SnapshotSeq uint64
	AnchorOK    bool
	Deleted     bool
}

// ProjectionLoader is an optional single-RTT read extension on EventLog.
// Built-in and external storage backends may implement it to fuse tombstone
// checks, snapshot reads, and event tail reads without privileged kernel hooks.
type ProjectionLoader interface {
	DeletionGuard
	LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (LogProjection, error)
	SyncProjection(ctx context.Context, scope Scope, afterSeq uint64) (LogProjectionDelta, error)
}

// LiveHeadReader is an optional single-RTT extension on EventLog that verifies
// the current log head, deletion tombstones, and slot ownership together.
type LiveHeadReader interface {
	DeletionGuard
	CheckLiveHead(ctx context.Context, scope Scope, expected uint64) (deleted bool, err error)
}

// ProposalBatchWriter is an optional single-RTT extension on EffectBackend that
// commits a proposal receipt together with its planned effects inside an active
// session transaction.
type ProposalBatchWriter interface {
	InsertWithProposalReceipt(ctx context.Context, proposals ProposalStore, rows []Effect, receipt ProposalReceipt) error
}

// OutputFastCompleter is an optional single-RTT extension on EffectBackend for
// local output effects that have no external dispatch window.
type OutputFastCompleter interface {
	CompleteOutputFast(ctx context.Context, expected, updated Effect, receiptID string, now time.Time) error
}

// TombstoneBlocker is an optional single-RTT extension on TombstoneReader that
// evaluates session and end-user deletion barriers in a single round-trip.
type TombstoneBlocker interface {
	Blocked(ctx context.Context, scope Scope) (bool, error)
}

// LogUnwrapper is implemented by EventLog wrappers (such as transaction guards)
// so SnapshotLogIntegrator can inspect the underlying storage handle.
type LogUnwrapper interface {
	UnwrapLog() EventLog
}

// TombstoneUnwrapper is implemented by TombstoneReader wrappers so DeletionGuard
// checks compare the underlying tombstone backend.
type TombstoneUnwrapper interface {
	UnwrapTombstones() TombstoneReader
}

// SnapshotLogIntegrator is an optional extension on SnapshotStore reporting
// whether it shares a single storage boundary with log for fused reads.
type SnapshotLogIntegrator interface {
	IntegratedWithLog(log EventLog) bool
}
