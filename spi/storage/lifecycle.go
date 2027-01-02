package storage

import (
	"context"
	"errors"
	"slices"
	"time"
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

// TargetFilter matches a single TargetID (Only) or excludes a set of TargetIDs (Except).
type TargetFilter struct {
	Only   string
	Except []string
}

// Match reports whether targetID satisfies this filter.
func (f TargetFilter) Match(targetID string) bool {
	if f.Only != "" {
		return targetID == f.Only
	}
	return !slices.Contains(f.Except, targetID)
}

// SessionIndex persists session discovery, ownership lookup, and retention metadata.
type SessionIndex interface {
	Put(ctx context.Context, s *SessionRecord) (inserted bool, err error)
	Touch(ctx context.Context, endUser, id string, at time.Time) error
	SetNextDue(ctx context.Context, endUser, id string, at time.Time) error
	ScheduledAfter(ctx context.Context, businessLine, afterID string, limit int) ([]string, error)
	MarkClosed(ctx context.Context, endUser, id string, at time.Time) error
	Get(ctx context.Context, endUser, id string) (*SessionRecord, error)
	LookupSession(ctx context.Context, id string) (*SessionRecord, error)
	List(ctx context.Context, businessLine, endUser, cursor string, limit int) (page []*SessionRecord, next string, err error)
	ListStable(ctx context.Context, businessLine, endUser, cursor string, limit int) (page []*SessionRecord, next string, err error)
	ListStableVisible(ctx context.Context, businessLine, endUser, cursor string, limit int) (page []*SessionRecord, next string, err error)
	IDsOf(ctx context.Context, businessLine, endUser string) ([]string, error)
	IdleBefore(ctx context.Context, businessLine string, filter TargetFilter, before time.Time, limit int) ([]string, error)
	ClosedBefore(ctx context.Context, businessLine string, filter TargetFilter, before time.Time, limit int) ([]string, error)
	DueBefore(ctx context.Context, businessLine string, before time.Time, limit int) ([]string, error)
	Delete(ctx context.Context, endUser, id string) error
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

// TombstoneReader is the compile-time read-only deletion barrier view exposed
// on read paths so callers cannot mutate tombstones.
type TombstoneReader interface {
	Get(ctx context.Context, sessionID string) (*SessionTombstone, error)
	GetEndUser(ctx context.Context, businessLine, endUser string) (*EndUserTombstone, error)
	Blocked(ctx context.Context, scope Scope) (bool, error)
	Request(ctx context.Context, id string) (*DeletionRequest, error)
}

// DeletionStore records durable session and end-user deletion tombstones that
// immediately block new writes to erased resources (EventLogTombstone invariant).
type DeletionStore interface {
	TombstoneReader
	MarkEndUser(ctx context.Context, b *EndUserTombstone) (*EndUserTombstone, error)
	AddEndUserSessions(ctx context.Context, b *EndUserTombstone, sids []string) error
	SealEndUser(ctx context.Context, b *EndUserTombstone) error
	PendingEndUsers(ctx context.Context, limit int) ([]*EndUserTombstone, error)
	CompleteEndUser(ctx context.Context, b *EndUserTombstone, at, expires time.Time) error
	PruneEndUsers(ctx context.Context, now time.Time, limit int, cleanup func(context.Context, string, string) error) error
	ConfirmCreationReplay(ctx context.Context, sessionID string) error
	WithdrawCreation(ctx context.Context, t *SessionTombstone) (bool, error)
	Mark(ctx context.Context, t *SessionTombstone) (bool, error)
	Complete(ctx context.Context, sessionID string, at time.Time) error
	Pending(ctx context.Context, limit int) ([]string, error)
	CreateRequest(ctx context.Context, r *DeletionRequest) error
}

// DeletionWatcher is an optional extension on DeletionStore that notifies
// streaming subscribers when a session tombstone is written.
type DeletionWatcher interface {
	WaitDeleted(ctx context.Context, sessionID string) error
}

type scanAfterKey struct{}

// WithScanAfter attaches an exclusive session_id lower-bound cursor to ctx for
// deterministic paginated sweeps over SessionIndex (IdleBefore / ClosedBefore).
func WithScanAfter(ctx context.Context, sessionID string) context.Context {
	if sessionID == "" {
		return ctx
	}
	return context.WithValue(ctx, scanAfterKey{}, sessionID)
}

// ScanAfter returns the exclusive session_id cursor attached by WithScanAfter.
func ScanAfter(ctx context.Context) string {
	id, _ := ctx.Value(scanAfterKey{}).(string)
	return id
}

// Deleted reports whether a session deletion tombstone exists.
func Deleted(ctx context.Context, d TombstoneReader, sessionID string) (bool, error) {
	if d == nil {
		return false, nil
	}
	_, err := d.Get(ctx, sessionID)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// EndUserDeleted reports whether an active or grace-period end-user erasure barrier exists.
func EndUserDeleted(ctx context.Context, d TombstoneReader, businessLine, endUser string) (bool, error) {
	if d == nil || endUser == "" {
		return false, nil
	}
	_, err := d.GetEndUser(ctx, businessLine, endUser)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Blocked reports whether either the session or its owning end-user has an active
// deletion barrier.
func Blocked(ctx context.Context, d TombstoneReader, scope Scope) (bool, error) {
	if d == nil {
		return false, nil
	}
	return d.Blocked(ctx, scope)
}
