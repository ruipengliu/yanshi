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

// AgentFilter matches a single TargetID (Only) or excludes a set of TargetIDs (Except).
type AgentFilter struct {
	Only   string
	Except []string
}

// Match reports whether agent satisfies this filter.
func (f AgentFilter) Match(agent string) bool {
	if f.Only != "" {
		return agent == f.Only
	}
	return !slices.Contains(f.Except, agent)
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
	IdleBefore(ctx context.Context, businessLine string, filter AgentFilter, before time.Time, limit int) ([]string, error)
	ClosedBefore(ctx context.Context, businessLine string, filter AgentFilter, before time.Time, limit int) ([]string, error)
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

// EndUserTombstoneReader is the read-only view of end-user erasure barriers.
type EndUserTombstoneReader interface {
	GetEndUser(ctx context.Context, businessLine, endUser string) (*EndUserTombstone, error)
}

// TombstoneReader is the compile-time read-only deletion barrier view exposed
// on read paths so callers cannot mutate tombstones.
type TombstoneReader interface {
	EndUserTombstoneReader
	Get(ctx context.Context, sessionID string) (*SessionTombstone, error)
	Request(ctx context.Context, id string) (*DeletionRequest, error)
}

// EndUserDeletions persists end-user erasure barriers through their grace window.
type EndUserDeletions interface {
	EndUserTombstoneReader
	MarkEndUser(ctx context.Context, b *EndUserTombstone) (*EndUserTombstone, error)
	AddEndUserSessions(ctx context.Context, b *EndUserTombstone, sids []string) error
	SealEndUser(ctx context.Context, b *EndUserTombstone) error
	PendingEndUsers(ctx context.Context, limit int) ([]*EndUserTombstone, error)
	CompleteEndUser(ctx context.Context, b *EndUserTombstone, at, expires time.Time) error
	PruneEndUsers(ctx context.Context, now time.Time, limit int, cleanup func(context.Context, string, string) error) error
}

// DeletionStore records durable session and end-user deletion tombstones that
// immediately block new writes to erased resources (EventLogTombstone invariant).
type DeletionStore interface {
	TombstoneReader
	EndUserDeletions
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

// TombstoneBlocker is an optional single-RTT extension on TombstoneReader for
// SQL/remote backends that check session and end-user barriers in one query.
// In-memory and decorator implementations should omit it so Get/GetEndUser
// overrides are never bypassed via struct embedding.
type TombstoneBlocker interface {
	Blocked(ctx context.Context, scope Scope) (bool, error)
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
func EndUserDeleted(ctx context.Context, d EndUserTombstoneReader, businessLine, endUser string) (bool, error) {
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
// deletion barrier, using TombstoneBlocker when implemented by d.
func Blocked(ctx context.Context, d TombstoneReader, scope Scope) (bool, error) {
	if d == nil {
		return false, nil
	}
	if combined, ok := d.(TombstoneBlocker); ok {
		return combined.Blocked(ctx, scope)
	}
	if gone, err := Deleted(ctx, d, scope.SessionID); gone || err != nil {
		return gone, err
	}
	return EndUserDeleted(ctx, d, scope.BusinessLine, scope.EndUser)
}
