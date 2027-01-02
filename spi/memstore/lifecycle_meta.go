package memstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type deletionStore struct{ e *Engine }
type sessionIndex struct{ e *Engine }
type artifactMetaStore struct{ e *Engine }
type snapshotStore struct{ e *Engine }
type inputIndexStore struct{ e *Engine }
type interactionIndexStore struct{ e *Engine }

var (
	_ storage.DeletionStore         = deletionStore{}
	_ storage.DeletionWatcher       = deletionStore{}
	_ storage.SessionIndex          = sessionIndex{}
	_ storage.ArtifactMetaStore     = artifactMetaStore{}
	_ storage.SnapshotStore         = snapshotStore{}
	_ storage.InputIndexStore       = inputIndexStore{}
	_ storage.InteractionIndexStore = interactionIndexStore{}
)

// --- DeletionStore ---

func (d deletionStore) Get(ctx context.Context, sessionID string) (*storage.SessionTombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	t := d.e.tombstones[sessionID]
	if t == nil {
		return nil, storage.ErrNotFound
	}
	cp := *t
	return &cp, nil
}

func (d deletionStore) GetEndUser(ctx context.Context, businessLine, endUser string) (*storage.EndUserTombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	b := d.e.euTombstones[[2]string{businessLine, endUser}]
	if b == nil {
		return nil, storage.ErrNotFound
	}
	cp := *b
	cp.Sessions = slices.Clone(b.Sessions)
	return &cp, nil
}

func (d deletionStore) Blocked(ctx context.Context, scope storage.Scope) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	return d.e.blockedLocked(scope), nil
}

func (d deletionStore) Request(ctx context.Context, id string) (*storage.DeletionRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	r := d.e.delRequests[id]
	if r == nil {
		return nil, storage.ErrNotFound
	}
	cp := *r
	for _, t := range d.e.tombstones {
		if t.RequestID == id {
			cp.Sessions++
			if !t.CompletedAt.IsZero() {
				cp.Completed++
			}
		}
	}
	return &cp, nil
}

func (d deletionStore) ConfirmCreationReplay(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.e.mu.Lock()
	if d.e.tombstones[sessionID] != nil {
		d.e.mu.Unlock()
		return storage.ErrGone
	}
	if d.e.confirmedCreations[sessionID] {
		d.e.mu.Unlock()
		return nil
	}
	if err := d.e.persistLocked(walOpConfirmCreation, sessionID); err != nil {
		d.e.mu.Unlock()
		return err
	}
	d.e.confirmedCreations[sessionID] = true
	compact := d.e.prepareCompactLocked()
	d.e.mu.Unlock()
	compact.run()
	return nil
}

func (d deletionStore) WithdrawCreation(ctx context.Context, t *storage.SessionTombstone) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	d.e.mu.Lock()
	if d.e.confirmedCreations[t.SessionID] {
		d.e.mu.Unlock()
		return false, nil
	}
	if s := d.e.logs[t.SessionID]; s != nil && s.baseSeq+uint64(len(s.events)) > 1 {
		d.e.mu.Unlock()
		return false, nil
	}
	if _, exists := d.e.tombstones[t.SessionID]; exists {
		d.e.mu.Unlock()
		return false, nil
	}
	cp := *t
	env := storage.OutboxEnvelope{
		EnvelopeID:        storage.OutboxID(t.SessionID, 0, storage.OutboxSessionDeleted),
		BusinessLine:      t.BusinessLine,
		SessionID:         t.SessionID,
		Kind:              storage.OutboxSessionDeleted,
		Reason:            t.Reason,
		DeletionRequestID: t.RequestID,
	}
	if err := storage.ValidateOutboxEnvelope(env); err != nil {
		d.e.mu.Unlock()
		return false, err
	}
	if err := d.e.persistLocked(walOpMarkSession, walMarkSession{Tombstone: cp, Envelope: env}); err != nil {
		d.e.mu.Unlock()
		return false, err
	}
	d.e.applyMarkSessionLocked(cp, env)
	compact := d.e.prepareCompactLocked()
	d.e.mu.Unlock()
	compact.run()
	d.e.notify(eventbus.TopicDeletions, t.SessionID)
	d.e.notify(eventbus.TopicAuthority, "ses:"+t.SessionID)
	d.e.notify(eventbus.TopicOutbox, "")
	return true, nil
}

func (d deletionStore) Mark(ctx context.Context, t *storage.SessionTombstone) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	d.e.mu.Lock()
	if _, exists := d.e.tombstones[t.SessionID]; exists {
		d.e.mu.Unlock()
		return false, nil
	}
	cp := *t
	env := storage.OutboxEnvelope{
		EnvelopeID:        storage.OutboxID(t.SessionID, 0, storage.OutboxSessionDeleted),
		BusinessLine:      t.BusinessLine,
		SessionID:         t.SessionID,
		Kind:              storage.OutboxSessionDeleted,
		Reason:            t.Reason,
		DeletionRequestID: t.RequestID,
	}
	if err := storage.ValidateOutboxEnvelope(env); err != nil {
		d.e.mu.Unlock()
		return false, err
	}
	if err := d.e.persistLocked(walOpMarkSession, walMarkSession{Tombstone: cp, Envelope: env}); err != nil {
		d.e.mu.Unlock()
		return false, err
	}
	d.e.applyMarkSessionLocked(cp, env)
	compact := d.e.prepareCompactLocked()
	d.e.mu.Unlock()
	compact.run()
	d.e.notify(eventbus.TopicDeletions, t.SessionID)
	d.e.notify(eventbus.TopicAuthority, "ses:"+t.SessionID)
	d.e.notify(eventbus.TopicOutbox, "")
	return true, nil
}

func (e *Engine) applyMarkSessionLocked(t storage.SessionTombstone, env storage.OutboxEnvelope) {
	cp := t
	delete(e.confirmedCreations, t.SessionID)
	e.tombstones[t.SessionID] = &cp
	if ch, ok := e.tombstoneWaiters[t.SessionID]; ok {
		close(ch)
		delete(e.tombstoneWaiters, t.SessionID)
	}
	if !e.outboxIDs[env.EnvelopeID] {
		if err := storage.ValidateOutboxEnvelope(env); err == nil {
			lines := e.appendOutboxLocked([]storage.OutboxEnvelope{env}, e.allocTxIDLocked())
			if len(lines) > 0 {
				e.notifyOutboxLinesLocked(lines)
			}
		}
	}
}

func (d deletionStore) Complete(ctx context.Context, sessionID string, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.e.mu.Lock()
	t := d.e.tombstones[sessionID]
	if t == nil || !t.CompletedAt.IsZero() {
		d.e.mu.Unlock()
		return nil
	}
	if err := d.e.persistLocked(walOpCompleteSession, walCompleteSession{SessionID: sessionID, At: at}); err != nil {
		d.e.mu.Unlock()
		return err
	}
	t.CompletedAt = at
	compact := d.e.prepareCompactLocked()
	d.e.mu.Unlock()
	compact.run()
	return nil
}

func (d deletionStore) Pending(ctx context.Context, afterID string, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	var out []string
	for id, t := range d.e.tombstones {
		if t.CompletedAt.IsZero() && (afterID == "" || id > afterID) {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (d deletionStore) RequestInfo(ctx context.Context, id string) (*storage.DeletionRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	r := d.e.delRequests[id]
	if r == nil {
		return nil, storage.ErrNotFound
	}
	cp := *r
	cp.Sessions, cp.Completed = 0, 0
	return &cp, nil
}

func (d deletionStore) CountRequest(ctx context.Context, id string) (int, int, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	var total, completed int
	for _, t := range d.e.tombstones {
		if t.RequestID == id {
			total++
			if !t.CompletedAt.IsZero() {
				completed++
			}
		}
	}
	return total, completed, nil
}

func (d deletionStore) CreateRequest(ctx context.Context, r *storage.DeletionRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.e.mu.Lock()
	if _, exists := d.e.delRequests[r.ID]; exists {
		d.e.mu.Unlock()
		return nil
	}
	cp := *r
	if err := d.e.persistLocked(walOpCreateDelRequest, cp); err != nil {
		d.e.mu.Unlock()
		return err
	}
	d.e.delRequests[r.ID] = &cp
	compact := d.e.prepareCompactLocked()
	d.e.mu.Unlock()
	compact.run()
	return nil
}

func (d deletionStore) WaitDeleted(ctx context.Context, sessionID string) error {
	d.e.mu.Lock()
	if _, gone := d.e.tombstones[sessionID]; gone {
		d.e.mu.Unlock()
		return nil
	}
	ch := d.e.tombstoneWaiters[sessionID]
	if ch == nil {
		ch = make(chan struct{})
		d.e.tombstoneWaiters[sessionID] = ch
	}
	d.e.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d deletionStore) MarkEndUser(ctx context.Context, b *storage.EndUserTombstone) (*storage.EndUserTombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	k := [2]string{b.BusinessLine, b.EndUser}
	d.e.mu.Lock()
	if old := d.e.euTombstones[k]; old != nil {
		cp := *old
		cp.Sessions = slices.Clone(old.Sessions)
		d.e.mu.Unlock()
		return &cp, nil
	}
	cp := *b
	cp.Sessions = slices.Clone(b.Sessions)
	cp.Revision = 1
	if err := d.e.persistLocked(walOpPutEndUser, cp); err != nil {
		d.e.mu.Unlock()
		return nil, err
	}
	d.e.euTombstones[k] = &cp
	out := cp
	out.Sessions = slices.Clone(cp.Sessions)
	compact := d.e.prepareCompactLocked()
	d.e.mu.Unlock()
	compact.run()
	d.e.notify(eventbus.TopicAuthority, "eu:"+b.EndUser)
	return &out, nil
}

func (d deletionStore) AddEndUserSessions(ctx context.Context, b *storage.EndUserTombstone, sids []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	k := [2]string{b.BusinessLine, b.EndUser}
	d.e.mu.Lock()
	cur := d.e.euTombstones[k]
	if cur == nil || cur.RequestID != b.RequestID || !cur.CompletedAt.IsZero() {
		d.e.mu.Unlock()
		return nil
	}
	seen := make(map[string]bool, len(cur.Sessions))
	for _, s := range cur.Sessions {
		seen[s] = true
	}
	merged := slices.Clone(cur.Sessions)
	added := false
	for _, s := range sids {
		if !seen[s] {
			seen[s] = true
			merged = append(merged, s)
			added = true
		}
	}
	if !added {
		d.e.mu.Unlock()
		return nil
	}
	cp := *cur
	cp.Sessions = merged
	cp.Revision++
	if err := d.e.persistLocked(walOpPutEndUser, cp); err != nil {
		d.e.mu.Unlock()
		return err
	}
	d.e.euTombstones[k] = &cp
	compact := d.e.prepareCompactLocked()
	d.e.mu.Unlock()
	compact.run()
	return nil
}

func (d deletionStore) SealEndUser(ctx context.Context, b *storage.EndUserTombstone) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	k := [2]string{b.BusinessLine, b.EndUser}
	d.e.mu.Lock()
	cur := d.e.euTombstones[k]
	if cur == nil || cur.RequestID != b.RequestID || !cur.CompletedAt.IsZero() || cur.Sealed {
		d.e.mu.Unlock()
		return nil
	}
	cp := *cur
	cp.Sessions = slices.Clone(cur.Sessions)
	cp.Sealed = true
	if err := d.e.persistLocked(walOpPutEndUser, cp); err != nil {
		d.e.mu.Unlock()
		return err
	}
	d.e.euTombstones[k] = &cp
	compact := d.e.prepareCompactLocked()
	d.e.mu.Unlock()
	compact.run()
	return nil
}

func (d deletionStore) PendingEndUsers(ctx context.Context, limit int) ([]*storage.EndUserTombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	var out []*storage.EndUserTombstone
	for _, b := range d.e.euTombstones {
		if b.Sealed && b.CompletedAt.IsZero() {
			cp := *b
			cp.Sessions = slices.Clone(b.Sessions)
			out = append(out, &cp)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].BusinessLine != out[j].BusinessLine {
			return out[i].BusinessLine < out[j].BusinessLine
		}
		return out[i].EndUser < out[j].EndUser
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (d deletionStore) CompleteEndUser(ctx context.Context, b *storage.EndUserTombstone, at, expires time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	k := [2]string{b.BusinessLine, b.EndUser}
	d.e.mu.Lock()
	cur := d.e.euTombstones[k]
	if cur == nil || cur.RequestID != b.RequestID || !cur.Sealed || cur.Revision != b.Revision || !cur.CompletedAt.IsZero() {
		d.e.mu.Unlock()
		return nil
	}
	cp := *cur
	cp.Sessions = slices.Clone(cur.Sessions)
	cp.CompletedAt = at
	cp.ExpiresAt = expires
	if err := d.e.persistLocked(walOpPutEndUser, cp); err != nil {
		d.e.mu.Unlock()
		return err
	}
	d.e.euTombstones[k] = &cp
	compact := d.e.prepareCompactLocked()
	d.e.mu.Unlock()
	compact.run()
	return nil
}

func (d deletionStore) PruneEndUsers(ctx context.Context, now time.Time, limit int, cleanup func(context.Context, string, string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.e.mu.Lock()
	var expired []*storage.EndUserTombstone
	for _, b := range d.e.euTombstones {
		if b.Sealed && !b.CompletedAt.IsZero() && !b.ExpiresAt.IsZero() && !now.Before(b.ExpiresAt) {
			cp := *b
			expired = append(expired, &cp)
		}
	}
	d.e.mu.Unlock()
	sort.Slice(expired, func(i, j int) bool {
		if expired[i].BusinessLine != expired[j].BusinessLine {
			return expired[i].BusinessLine < expired[j].BusinessLine
		}
		return expired[i].EndUser < expired[j].EndUser
	})
	if limit > 0 && len(expired) > limit {
		expired = expired[:limit]
	}
	var errs []error
	for _, b := range expired {
		if cleanup != nil {
			if err := cleanup(ctx, b.BusinessLine, b.EndUser); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		k := [2]string{b.BusinessLine, b.EndUser}
		d.e.mu.Lock()
		var compact pendingCompaction
		if cur := d.e.euTombstones[k]; cur != nil && cur.RequestID == b.RequestID && cur.Revision == b.Revision {
			if err := d.e.persistLocked(walOpDeleteEndUser, k); err != nil {
				d.e.mu.Unlock()
				errs = append(errs, err)
				continue
			}
			delete(d.e.euTombstones, k)
			compact = d.e.prepareCompactLocked()
		}
		d.e.mu.Unlock()
		compact.run()
	}
	return errors.Join(errs...)
}

// --- SessionIndex ---

func (idx sessionIndex) Put(ctx context.Context, s *storage.SessionRecord) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	idx.e.mu.Lock()
	if _, exists := idx.e.sessions[s.ID]; exists {
		idx.e.mu.Unlock()
		return false, nil
	}
	cp := *s
	if err := idx.e.persistLocked(walOpPutSession, cp); err != nil {
		idx.e.mu.Unlock()
		return false, err
	}
	idx.e.sessions[s.ID] = &cp
	compact := idx.e.prepareCompactLocked()
	idx.e.mu.Unlock()
	compact.run()
	return true, nil
}

func (idx sessionIndex) Touch(ctx context.Context, endUser, id string, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.e.mu.Lock()
	s := idx.e.sessions[id]
	if s == nil || s.EndUser != endUser || !at.After(s.LastInputAt) {
		idx.e.mu.Unlock()
		return nil
	}
	cp := *s
	cp.LastInputAt = at
	if err := idx.e.persistLocked(walOpPutSession, cp); err != nil {
		idx.e.mu.Unlock()
		return err
	}
	idx.e.sessions[id] = &cp
	compact := idx.e.prepareCompactLocked()
	idx.e.mu.Unlock()
	compact.run()
	return nil
}

func (idx sessionIndex) SetNextDue(ctx context.Context, endUser, id string, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.e.mu.Lock()
	s := idx.e.sessions[id]
	if s == nil || s.EndUser != endUser || s.NextDue.Equal(at) {
		idx.e.mu.Unlock()
		return nil
	}
	cp := *s
	cp.NextDue = at
	if err := idx.e.persistLocked(walOpPutSession, cp); err != nil {
		idx.e.mu.Unlock()
		return err
	}
	idx.e.sessions[id] = &cp
	compact := idx.e.prepareCompactLocked()
	idx.e.mu.Unlock()
	compact.run()
	return nil
}

func (idx sessionIndex) ScheduledAfter(ctx context.Context, businessLine, afterID string, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.e.mu.Lock()
	defer idx.e.mu.Unlock()
	var out []string
	for _, s := range idx.e.sessions {
		if s.BusinessLine == businessLine && s.ClosedAt.IsZero() && !s.NextDue.IsZero() && s.ID > afterID {
			out = append(out, s.ID)
		}
	}
	sort.Strings(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (idx sessionIndex) MarkClosed(ctx context.Context, endUser, id string, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.e.mu.Lock()
	s := idx.e.sessions[id]
	if s == nil || s.EndUser != endUser || !s.ClosedAt.IsZero() {
		idx.e.mu.Unlock()
		return nil
	}
	cp := *s
	cp.ClosedAt = at
	if err := idx.e.persistLocked(walOpPutSession, cp); err != nil {
		idx.e.mu.Unlock()
		return err
	}
	idx.e.sessions[id] = &cp
	compact := idx.e.prepareCompactLocked()
	idx.e.mu.Unlock()
	compact.run()
	return nil
}

func (idx sessionIndex) Get(ctx context.Context, endUser, id string) (*storage.SessionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.e.mu.Lock()
	defer idx.e.mu.Unlock()
	s := idx.e.sessions[id]
	if s == nil || s.EndUser != endUser {
		return nil, storage.ErrNotFound
	}
	cp := *s
	return &cp, nil
}

func (idx sessionIndex) LookupSession(ctx context.Context, id string) (*storage.SessionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.e.mu.Lock()
	defer idx.e.mu.Unlock()
	s := idx.e.sessions[id]
	if s == nil {
		return nil, storage.ErrNotFound
	}
	cp := *s
	return &cp, nil
}

func decodeListCursor(c string) (time.Time, string, error) {
	n, id, ok := strings.Cut(c, ":")
	ns, err := strconv.ParseInt(n, 10, 64)
	if !ok || err != nil {
		return time.Time{}, "", fmt.Errorf("%w: invalid cursor", storage.ErrInvalid)
	}
	return time.Unix(0, ns).UTC(), id, nil
}

func encodeListCursor(s *storage.SessionRecord) string {
	return strconv.FormatInt(s.LastInputAt.UnixNano(), 10) + ":" + s.ID
}

func (idx sessionIndex) List(ctx context.Context, q storage.SessionListQuery) ([]*storage.SessionRecord, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if q.OrderByID {
		if q.BusinessLine == "" || q.EndUser == "" || q.Limit < 1 || q.Limit > 200 {
			return nil, "", storage.ErrInvalid
		}
		idx.e.mu.Lock()
		var rows []*storage.SessionRecord
		for _, s := range idx.e.sessions {
			if s.BusinessLine != q.BusinessLine || s.EndUser != q.EndUser {
				continue
			}
			if !q.IncludeHidden && s.HiddenFromList {
				continue
			}
			if q.Cursor != "" && s.ID <= q.Cursor {
				continue
			}
			cp := *s
			rows = append(rows, &cp)
		}
		idx.e.mu.Unlock()
		sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
		var next string
		if len(rows) > q.Limit {
			rows = rows[:q.Limit]
			next = rows[len(rows)-1].ID
		}
		return rows, next, nil
	}

	var curT time.Time
	var curID string
	if q.Cursor != "" {
		var err error
		curT, curID, err = decodeListCursor(q.Cursor)
		if err != nil {
			return nil, "", err
		}
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 50
	}
	idx.e.mu.Lock()
	var rows []*storage.SessionRecord
	for _, s := range idx.e.sessions {
		if (!q.IncludeHidden && s.HiddenFromList) || s.BusinessLine != q.BusinessLine {
			continue
		}
		if q.EndUser != "" && s.EndUser != q.EndUser {
			continue
		}
		if q.Cursor != "" && !s.LastInputAt.Before(curT) && (!s.LastInputAt.Equal(curT) || s.ID >= curID) {
			continue
		}
		cp := *s
		rows = append(rows, &cp)
	}
	idx.e.mu.Unlock()
	sort.Slice(rows, func(i, j int) bool {
		if !rows[i].LastInputAt.Equal(rows[j].LastInputAt) {
			return rows[i].LastInputAt.After(rows[j].LastInputAt)
		}
		return rows[i].ID > rows[j].ID
	})
	var next string
	if len(rows) > limit {
		rows = rows[:limit]
		next = encodeListCursor(rows[len(rows)-1])
	}
	return rows, next, nil
}

func (idx sessionIndex) IDsOf(ctx context.Context, businessLine, endUser string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.e.mu.Lock()
	var rows []*storage.SessionRecord
	for _, s := range idx.e.sessions {
		if s.BusinessLine == businessLine && s.EndUser == endUser {
			cp := *s
			rows = append(rows, &cp)
		}
	}
	idx.e.mu.Unlock()
	sort.Slice(rows, func(i, j int) bool {
		if !rows[i].LastInputAt.Equal(rows[j].LastInputAt) {
			return rows[i].LastInputAt.After(rows[j].LastInputAt)
		}
		return rows[i].ID > rows[j].ID
	})
	out := make([]string, len(rows))
	for i, s := range rows {
		out[i] = s.ID
	}
	return out, nil
}

func (idx sessionIndex) IdleBefore(ctx context.Context, businessLine string, filter storage.TargetFilter, before time.Time, afterID string, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.e.mu.Lock()
	defer idx.e.mu.Unlock()
	var out []string
	for _, s := range idx.e.sessions {
		if s.BusinessLine != businessLine || !s.ClosedAt.IsZero() || !s.NextDue.IsZero() || !filter.Match(s.TargetID) {
			continue
		}
		if !s.LastInputAt.Before(before) || (afterID != "" && s.ID <= afterID) {
			continue
		}
		out = append(out, s.ID)
	}
	sort.Strings(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (idx sessionIndex) ClosedBefore(ctx context.Context, businessLine string, filter storage.TargetFilter, before time.Time, afterID string, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.e.mu.Lock()
	defer idx.e.mu.Unlock()
	var out []string
	for _, s := range idx.e.sessions {
		if s.BusinessLine != businessLine || s.ClosedAt.IsZero() || !filter.Match(s.TargetID) {
			continue
		}
		if !s.ClosedAt.Before(before) || (afterID != "" && s.ID <= afterID) {
			continue
		}
		out = append(out, s.ID)
	}
	sort.Strings(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (idx sessionIndex) DueBefore(ctx context.Context, businessLine string, before time.Time, afterID string, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.e.mu.Lock()
	defer idx.e.mu.Unlock()
	var out []string
	for _, s := range idx.e.sessions {
		if (businessLine != "" && s.BusinessLine != businessLine) || s.DeleteAt.IsZero() || !s.DeleteAt.Before(before) {
			continue
		}
		if afterID != "" && s.ID <= afterID {
			continue
		}
		out = append(out, s.ID)
	}
	sort.Strings(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (idx sessionIndex) Delete(ctx context.Context, endUser, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.e.mu.Lock()
	s := idx.e.sessions[id]
	if s == nil || s.EndUser != endUser {
		idx.e.mu.Unlock()
		return nil
	}
	if err := idx.e.persistLocked(walOpDeleteSession, id); err != nil {
		idx.e.mu.Unlock()
		return err
	}
	delete(idx.e.sessions, id)
	compact := idx.e.prepareCompactLocked()
	idx.e.mu.Unlock()
	compact.run()
	return nil
}

// --- ArtifactMetaStore ---

func (a artifactMetaStore) Create(ctx context.Context, m *storage.ArtifactMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, unlock := a.e.lockSessionCtx(ctx, m.SessionID)
	a.e.mu.Lock()
	if a.e.blockedLocked(storage.Scope{SessionID: m.SessionID}) {
		a.e.mu.Unlock()
		unlock()
		return storage.ErrGone
	}
	if old := a.e.artifacts[m.ID]; old != nil && old.Blocked() {
		a.e.mu.Unlock()
		unlock()
		return storage.ErrNotFound
	}
	cp := *m
	if cp.PurgeState == "" {
		cp.PurgeState = storage.ArtifactPurgeActive
	}
	if old := a.e.artifacts[m.ID]; old != nil && *old == cp {
		a.e.mu.Unlock()
		unlock()
		return nil
	}
	if err := a.e.persistLocked(walOpPutArtifact, cp); err != nil {
		a.e.mu.Unlock()
		unlock()
		return err
	}
	a.e.artifacts[m.ID] = &cp
	compact := a.e.prepareCompactLocked()
	a.e.mu.Unlock()
	unlock()
	compact.run()
	return nil
}

func (a artifactMetaStore) Get(ctx context.Context, sessionID, id string) (*storage.ArtifactMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	m := a.e.artifacts[id]
	if m == nil || m.SessionID != sessionID {
		return nil, storage.ErrNotFound
	}
	cp := *m
	return &cp, nil
}

func (a artifactMetaStore) Lookup(ctx context.Context, id string) (*storage.ArtifactMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	m := a.e.artifacts[id]
	if m == nil {
		return nil, storage.ErrNotFound
	}
	cp := *m
	return &cp, nil
}

func (a artifactMetaStore) List(ctx context.Context, sessionID string) ([]*storage.ArtifactMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	var out []*storage.ArtifactMeta
	for _, m := range a.e.artifacts {
		if m.SessionID == sessionID {
			cp := *m
			out = append(out, &cp)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (a artifactMetaStore) BlockSession(ctx context.Context, sessionID string, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.e.mu.Lock()
	hasUnblocked := false
	for _, m := range a.e.artifacts {
		if m.SessionID == sessionID && m.PurgeState != storage.ArtifactPurgePurged && m.BlockedAt.IsZero() {
			hasUnblocked = true
			break
		}
	}
	if !hasUnblocked {
		a.e.mu.Unlock()
		return nil
	}
	if err := a.e.persistLocked(walOpBlockArtifacts, walBlockArtifacts{SessionID: sessionID, At: at}); err != nil {
		a.e.mu.Unlock()
		return err
	}
	for id, m := range a.e.artifacts {
		if m.SessionID == sessionID && m.PurgeState != storage.ArtifactPurgePurged && m.BlockedAt.IsZero() {
			cp := *m
			cp.BlockedAt = at
			cp.PurgeState = storage.ArtifactPurgeBlocked
			a.e.artifacts[id] = &cp
		}
	}
	compact := a.e.prepareCompactLocked()
	a.e.mu.Unlock()
	compact.run()
	a.e.notify(eventbus.TopicAuthority, "ses:"+sessionID)
	return nil
}

func (a artifactMetaStore) Delete(ctx context.Context, sessionID, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.e.mu.Lock()
	m := a.e.artifacts[id]
	if m == nil || m.SessionID != sessionID {
		a.e.mu.Unlock()
		return nil
	}
	if err := a.e.persistLocked(walOpDeleteArtifact, id); err != nil {
		a.e.mu.Unlock()
		return err
	}
	delete(a.e.artifacts, id)
	compact := a.e.prepareCompactLocked()
	a.e.mu.Unlock()
	compact.run()
	a.e.notify(eventbus.TopicAuthority, "ses:"+sessionID)
	return nil
}

// --- SnapshotStore ---

func (s snapshotStore) Get(ctx context.Context, sessionID string) (*v1.SessionSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.e.mu.Lock()
	row, ok := s.e.snapshots[sessionID]
	s.e.mu.Unlock()
	if !ok {
		return nil, nil
	}
	return v1.UnmarshalSnapshot(row.data)
}

func (s snapshotStore) Put(ctx context.Context, snap *v1.SessionSnapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b, err := v1.MarshalSnapshot(snap)
	if err != nil {
		return err
	}
	sid := snap.GetSessionId()
	seq := snap.GetSeq()
	scope := storage.Scope{SessionID: sid}
	if created := snap.GetCreated(); created != nil && created.GetBusinessLine() != "" && created.GetEndUser() != "" {
		scope.BusinessLine = created.GetBusinessLine()
		scope.EndUser = created.GetEndUser()
	}
	_, unlock := s.e.lockSessionCtx(ctx, sid)
	s.e.mu.Lock()
	if s.e.blockedLocked(scope) {
		s.e.mu.Unlock()
		unlock()
		return nil
	}
	if old, ok := s.e.snapshots[sid]; ok {
		if old.seq > seq {
			s.e.mu.Unlock()
			unlock()
			return nil
		}
		if old.seq == seq {
			if string(old.data) == string(b) || s.e.opts.CanRepairSnapshot == nil {
				s.e.mu.Unlock()
				unlock()
				return nil
			}
			oldSnap, err := v1.UnmarshalSnapshot(old.data)
			if err != nil || !s.e.opts.CanRepairSnapshot(oldSnap, snap) {
				s.e.mu.Unlock()
				unlock()
				return nil
			}
		}
	}
	if err := s.e.persistLocked(walOpPutSnapshot, walPutSnapshot{SessionID: sid, Seq: seq, Data: b}); err != nil {
		s.e.mu.Unlock()
		unlock()
		return err
	}
	s.e.snapshots[sid] = memSnapshotRow{seq: seq, data: b}
	compact := s.e.prepareCompactLocked()
	s.e.mu.Unlock()
	unlock()
	compact.run()
	return nil
}

func (s snapshotStore) Delete(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.e.mu.Lock()
	if _, exists := s.e.snapshots[sessionID]; !exists {
		s.e.mu.Unlock()
		return nil
	}
	if err := s.e.persistLocked(walOpDeleteSnapshot, sessionID); err != nil {
		s.e.mu.Unlock()
		return err
	}
	delete(s.e.snapshots, sessionID)
	compact := s.e.prepareCompactLocked()
	s.e.mu.Unlock()
	compact.run()
	return nil
}

// HasSnapshot reports whether a snapshot row exists for sessionID.
func (e *Engine) HasSnapshot(sessionID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.snapshots[sessionID]
	return ok
}

// --- InputIndexStore ---

func (i inputIndexStore) Lookup(ctx context.Context, sid, inputID string, throughSeq uint64) ([]storage.InputAcceptance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	i.e.mu.Lock()
	defer i.e.mu.Unlock()
	if st, ok := i.e.inputState[sid]; !ok || st.IndexedThroughSeq < throughSeq {
		return nil, storage.ErrNotReady
	}
	var out []storage.InputAcceptance
	for _, r := range i.e.inputRows[sid] {
		if r.InputID == inputID && r.AcceptedSeq <= throughSeq {
			out = append(out, r)
		}
	}
	return out, nil
}

func (i inputIndexStore) Watermark(ctx context.Context, sid string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	i.e.mu.Lock()
	defer i.e.mu.Unlock()
	return i.e.inputState[sid].IndexedThroughSeq, nil
}

func (i inputIndexStore) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, unlock := i.e.lockSessionCtx(ctx, sid)
	i.e.mu.Lock()
	if i.e.blockedLocked(storage.Scope{SessionID: sid}) {
		i.e.mu.Unlock()
		unlock()
		return storage.ErrGone
	}
	curState := i.e.inputState[sid]
	nextState, newRows, err := storage.ApplyInputPage(curState, sid, after, events)
	if err != nil {
		i.e.mu.Unlock()
		unlock()
		return err
	}
	if nextState == curState && len(newRows) == 0 {
		i.e.mu.Unlock()
		unlock()
		return nil
	}
	raw := make([][]byte, len(events))
	for idx, ev := range events {
		b, err := v1.MarshalEvent(ev)
		if err != nil {
			i.e.mu.Unlock()
			unlock()
			return err
		}
		raw[idx] = b
	}
	if err := i.e.persistLocked(walOpBackfillInput, walBackfill{SessionID: sid, After: after, Events: raw}); err != nil {
		i.e.mu.Unlock()
		unlock()
		return err
	}
	i.e.inputState[sid] = nextState
	if len(newRows) > 0 {
		i.e.inputRows[sid] = append(i.e.inputRows[sid], newRows...)
	}
	compact := i.e.prepareCompactLocked()
	i.e.mu.Unlock()
	unlock()
	compact.run()
	return nil
}

func (i inputIndexStore) DeleteSession(ctx context.Context, sid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	i.e.mu.Lock()
	_, ok1 := i.e.inputState[sid]
	_, ok2 := i.e.inputRows[sid]
	if !ok1 && !ok2 {
		i.e.mu.Unlock()
		return nil
	}
	if err := i.e.persistLocked(walOpDeleteInputIndex, sid); err != nil {
		i.e.mu.Unlock()
		return err
	}
	delete(i.e.inputState, sid)
	delete(i.e.inputRows, sid)
	compact := i.e.prepareCompactLocked()
	i.e.mu.Unlock()
	compact.run()
	return nil
}

func (i inputIndexStore) HasSession(ctx context.Context, sid string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	i.e.mu.Lock()
	defer i.e.mu.Unlock()
	_, ok1 := i.e.inputState[sid]
	_, ok2 := i.e.inputRows[sid]
	return ok1 || ok2, nil
}

// --- InteractionIndexStore ---

func (i interactionIndexStore) Lookup(ctx context.Context, sid, id string, through uint64) (storage.InteractionRecord, error) {
	if err := ctx.Err(); err != nil {
		return storage.InteractionRecord{}, err
	}
	i.e.mu.Lock()
	defer i.e.mu.Unlock()
	if wm := i.e.interWatermark[sid]; wm < through {
		return storage.InteractionRecord{}, storage.ErrNotReady
	}
	row, ok := i.e.interRows[sid][id]
	if !ok {
		return storage.InteractionRecord{}, nil
	}
	row = row.At(through)
	row.ResponderScope = slices.Clone(row.ResponderScope)
	return row, nil
}

func (i interactionIndexStore) Watermark(ctx context.Context, sid string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	i.e.mu.Lock()
	defer i.e.mu.Unlock()
	return i.e.interWatermark[sid], nil
}

func (i interactionIndexStore) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, unlock := i.e.lockSessionCtx(ctx, sid)
	i.e.mu.Lock()
	if i.e.blockedLocked(storage.Scope{SessionID: sid}) {
		i.e.mu.Unlock()
		unlock()
		return storage.ErrGone
	}
	wm := i.e.interWatermark[sid]
	// Dry-run validation against empty applier before persisting to WAL.
	nextWM, err := storage.ApplyInteractionPage(storage.InteractionApplier{}, wm, sid, after, events)
	if err != nil {
		i.e.mu.Unlock()
		unlock()
		return err
	}
	if nextWM == wm {
		i.e.mu.Unlock()
		unlock()
		return nil
	}
	raw := make([][]byte, len(events))
	for idx, ev := range events {
		b, err := v1.MarshalEvent(ev)
		if err != nil {
			i.e.mu.Unlock()
			unlock()
			return err
		}
		raw[idx] = b
	}
	if err := i.e.persistLocked(walOpBackfillInter, walBackfill{SessionID: sid, After: after, Events: raw}); err != nil {
		i.e.mu.Unlock()
		unlock()
		return err
	}
	i.e.applyBackfillInterLocked(sid, after, events)
	compact := i.e.prepareCompactLocked()
	i.e.mu.Unlock()
	unlock()
	compact.run()
	return nil
}

func (e *Engine) applyBackfillInterLocked(sid string, after uint64, events []*v1.Event) {
	wm := e.interWatermark[sid]
	if nextWM, err := storage.ApplyInteractionPage(e.interactionApplierLocked(sid), wm, sid, after, events); err == nil {
		e.interWatermark[sid] = nextWM
	}
}

func (i interactionIndexStore) DeleteSession(ctx context.Context, sid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	i.e.mu.Lock()
	_, ok1 := i.e.interWatermark[sid]
	_, ok2 := i.e.interRows[sid]
	_, ok3 := i.e.interRuns[sid]
	if !ok1 && !ok2 && !ok3 {
		i.e.mu.Unlock()
		return nil
	}
	if err := i.e.persistLocked(walOpDeleteInterIndex, sid); err != nil {
		i.e.mu.Unlock()
		return err
	}
	delete(i.e.interWatermark, sid)
	delete(i.e.interRows, sid)
	delete(i.e.interRuns, sid)
	compact := i.e.prepareCompactLocked()
	i.e.mu.Unlock()
	compact.run()
	return nil
}

func (i interactionIndexStore) HasSession(ctx context.Context, sid string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	i.e.mu.Lock()
	defer i.e.mu.Unlock()
	_, ok1 := i.e.interWatermark[sid]
	_, ok2 := i.e.interRows[sid]
	_, ok3 := i.e.interRuns[sid]
	return ok1 || ok2 || ok3, nil
}
