package storagetest

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// --- Independent WorkQueue helper for JanitorQueue / SandboxQueue ---

type fakeQueue struct {
	mu        sync.Mutex
	nowFn     func() time.Time
	items     map[string]*fakeQueueItem
	nextSeq   uint64
	nextToken uint64
}

func newFakeQueue(nowFn func() time.Time) *fakeQueue {
	return &fakeQueue{nowFn: nowFn, items: make(map[string]*fakeQueueItem)}
}

func (q *fakeQueue) now() time.Time {
	if q.nowFn != nil {
		return q.nowFn()
	}
	return time.Now()
}

func (q *fakeQueue) Enqueue(ctx context.Context, sessionID string, class storage.WorkClass) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.now()
	if item, ok := q.items[sessionID]; ok {
		if class.Priority > item.class.Priority {
			item.class.Priority = class.Priority
		}
		if class.BusinessLine != "" {
			item.class.BusinessLine = class.BusinessLine
		}
		if item.leased {
			item.dirty = true
		} else {
			item.parkedAt = time.Time{}
		}
		return nil
	}
	q.nextSeq++
	q.items[sessionID] = &fakeQueueItem{
		sessionID:  sessionID,
		class:      class,
		enqueuedAt: now,
		order:      q.nextSeq,
	}
	return nil
}

func (q *fakeQueue) Claim(ctx context.Context, holder string, ttl time.Duration, pool storage.WorkPool) (*storage.WorkLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.now()
	var best *fakeQueueItem
	for _, item := range q.items {
		if item.leased && now.Before(item.expires) {
			continue
		}
		if !item.parkedAt.IsZero() && now.Before(item.parkedAt) {
			continue
		}
		if pool.SessionID != "" && item.sessionID != pool.SessionID {
			continue
		}
		if len(pool.BusinessLines) > 0 && !slices.Contains(pool.BusinessLines, item.class.BusinessLine) {
			continue
		}
		if item.class.Priority < pool.MinPriority {
			continue
		}
		if best == nil || item.class.Priority > best.class.Priority ||
			(item.class.Priority == best.class.Priority && item.order < best.order) {
			best = item
		}
	}
	if best == nil {
		return nil, storage.ErrEmpty
	}
	q.nextToken++
	best.leased = true
	best.holder = holder
	best.token = q.nextToken
	best.expires = now.Add(ttl)
	best.dirty = false
	best.parkedAt = time.Time{}
	return &storage.WorkLease{
		SessionID: best.sessionID,
		Class:     best.class,
		Holder:    holder,
		Token:     best.token,
		Expires:   best.expires,
		Waited:    now.Sub(best.enqueuedAt),
	}, nil
}

func (q *fakeQueue) Renew(ctx context.Context, lease *storage.WorkLease, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.now()
	item, ok := q.items[lease.SessionID]
	if !ok || !item.leased || item.token != lease.Token || !now.Before(item.expires) {
		return storage.ErrLeaseLost
	}
	item.expires = now.Add(ttl)
	lease.Expires = item.expires
	return nil
}

func (q *fakeQueue) Park(ctx context.Context, lease *storage.WorkLease, until time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.now()
	item, ok := q.items[lease.SessionID]
	if !ok || !item.leased || item.token != lease.Token || !now.Before(item.expires) {
		return storage.ErrLeaseLost
	}
	item.leased = false
	item.holder = ""
	item.token = 0
	if item.dirty {
		item.dirty = false
		item.parkedAt = time.Time{}
	} else {
		item.parkedAt = until
	}
	return nil
}

func (q *fakeQueue) Release(ctx context.Context, lease *storage.WorkLease, done bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.now()
	item, ok := q.items[lease.SessionID]
	if !ok || !item.leased || item.token != lease.Token || !now.Before(item.expires) {
		return storage.ErrLeaseLost
	}
	if done && !item.dirty {
		delete(q.items, lease.SessionID)
		return nil
	}
	item.leased = false
	item.holder = ""
	item.token = 0
	item.dirty = false
	item.parkedAt = time.Time{}
	return nil
}

func (q *fakeQueue) Remove(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.items, sessionID)
	return nil
}

func (q *fakeQueue) Depths(ctx context.Context) ([]storage.WorkDepth, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.now()
	byClass := make(map[storage.WorkClass]*storage.WorkDepth)
	for _, item := range q.items {
		if item.leased && now.Before(item.expires) {
			continue
		}
		if !item.parkedAt.IsZero() && now.Before(item.parkedAt) {
			continue
		}
		d, ok := byClass[item.class]
		if !ok {
			d = &storage.WorkDepth{Class: item.class}
			byClass[item.class] = d
		}
		d.Ready++
		if w := now.Sub(item.enqueuedAt); w > d.OldestWait {
			d.OldestWait = w
		}
	}
	out := make([]storage.WorkDepth, 0, len(byClass))
	for _, d := range byClass {
		out = append(out, *d)
	}
	return out, nil
}

// --- SessionIndex ---

type fakeSessionIndex struct{ b *FakeBackend }

func (idx fakeSessionIndex) Put(ctx context.Context, s *storage.SessionRecord) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if s == nil {
		return false, storage.ErrInvalid
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	if _, exists := idx.b.sessions[s.ID]; exists {
		return false, nil
	}
	cp := *s
	if cp.LastInputAt.IsZero() {
		cp.LastInputAt = cp.CreatedAt
	}
	idx.b.sessions[cp.ID] = cp
	return true, nil
}

func (idx fakeSessionIndex) Touch(ctx context.Context, _, id string, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	row, ok := idx.b.sessions[id]
	if !ok {
		return nil
	}
	if at.After(row.LastInputAt) {
		row.LastInputAt = at
		idx.b.sessions[id] = row
	}
	return nil
}

func (idx fakeSessionIndex) SetNextDue(ctx context.Context, _, id string, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	row, ok := idx.b.sessions[id]
	if !ok {
		return nil
	}
	row.NextDue = at
	idx.b.sessions[id] = row
	return nil
}

func (idx fakeSessionIndex) ScheduledAfter(ctx context.Context, businessLine, afterID string, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	var ids []string
	for _, s := range idx.b.sessions {
		if s.BusinessLine == businessLine && s.ClosedAt.IsZero() && !s.NextDue.IsZero() && s.ID > afterID {
			ids = append(ids, s.ID)
		}
	}
	slices.Sort(ids)
	if limit > 0 && len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}

func (idx fakeSessionIndex) MarkClosed(ctx context.Context, _, id string, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	row, ok := idx.b.sessions[id]
	if !ok || !row.ClosedAt.IsZero() {
		return nil
	}
	row.ClosedAt = at
	idx.b.sessions[id] = row
	return nil
}

func (idx fakeSessionIndex) Get(ctx context.Context, endUser, id string) (*storage.SessionRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	row, ok := idx.b.sessions[id]
	if !ok || (endUser != "" && row.EndUser != endUser) {
		return nil, storage.ErrNotFound
	}
	cp := row
	return &cp, nil
}

func (idx fakeSessionIndex) LookupSession(ctx context.Context, id string) (*storage.SessionRecord, error) {
	return idx.Get(ctx, "", id)
}

func (idx fakeSessionIndex) List(ctx context.Context, businessLine, endUser, cursor string, limit int) ([]*storage.SessionRecord, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	var rows []*storage.SessionRecord
	for _, s := range idx.b.sessions {
		if s.HiddenFromList || s.BusinessLine != businessLine {
			continue
		}
		if endUser != "" && s.EndUser != endUser {
			continue
		}
		cp := s
		rows = append(rows, &cp)
	}
	slices.SortFunc(rows, func(a, b *storage.SessionRecord) int {
		if c := b.LastInputAt.Compare(a.LastInputAt); c != 0 {
			return c
		}
		return strings.Compare(b.ID, a.ID)
	})
	if cursor != "" {
		i := 0
		for i < len(rows) && rows[i].ID != cursor {
			i++
		}
		if i < len(rows) {
			rows = rows[i+1:]
		} else {
			rows = nil
		}
	}
	if limit > 0 && len(rows) > limit {
		next := rows[limit-1].ID
		return rows[:limit], next, nil
	}
	return rows, "", nil
}

func (idx fakeSessionIndex) listStable(ctx context.Context, businessLine, endUser, cursor string, limit int, visibleOnly bool) ([]*storage.SessionRecord, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	var rows []*storage.SessionRecord
	for _, s := range idx.b.sessions {
		if s.BusinessLine != businessLine || (endUser != "" && s.EndUser != endUser) {
			continue
		}
		if visibleOnly && s.HiddenFromList {
			continue
		}
		if cursor != "" && s.ID <= cursor {
			continue
		}
		cp := s
		rows = append(rows, &cp)
	}
	slices.SortFunc(rows, func(a, b *storage.SessionRecord) int {
		return strings.Compare(a.ID, b.ID)
	})
	if limit > 0 && len(rows) > limit {
		return rows[:limit], rows[limit-1].ID, nil
	}
	return rows, "", nil
}

func (idx fakeSessionIndex) ListStable(ctx context.Context, bl, eu, cursor string, limit int) ([]*storage.SessionRecord, string, error) {
	return idx.listStable(ctx, bl, eu, cursor, limit, false)
}

func (idx fakeSessionIndex) ListStableVisible(ctx context.Context, bl, eu, cursor string, limit int) ([]*storage.SessionRecord, string, error) {
	return idx.listStable(ctx, bl, eu, cursor, limit, true)
}

func (idx fakeSessionIndex) IDsOf(ctx context.Context, businessLine, endUser string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	var rows []storage.SessionRecord
	for _, s := range idx.b.sessions {
		if s.BusinessLine == businessLine && s.EndUser == endUser {
			rows = append(rows, s)
		}
	}
	slices.SortFunc(rows, func(a, b storage.SessionRecord) int {
		if c := b.LastInputAt.Compare(a.LastInputAt); c != 0 {
			return c
		}
		return strings.Compare(b.ID, a.ID)
	})
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.ID
	}
	return out, nil
}

func matchAgentFilter(f storage.AgentFilter, targetID string) bool {
	if f.Only != "" {
		return targetID == f.Only
	}
	return !slices.Contains(f.Except, targetID)
}

func (idx fakeSessionIndex) IdleBefore(ctx context.Context, bl string, filter storage.AgentFilter, before time.Time, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	var out []string
	for _, s := range idx.b.sessions {
		if s.BusinessLine == bl && s.ClosedAt.IsZero() && s.NextDue.IsZero() && matchAgentFilter(filter, s.TargetID) && s.LastInputAt.Before(before) {
			out = append(out, s.ID)
		}
	}
	slices.Sort(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (idx fakeSessionIndex) ClosedBefore(ctx context.Context, bl string, filter storage.AgentFilter, before time.Time, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	var out []string
	for _, s := range idx.b.sessions {
		if s.BusinessLine == bl && !s.ClosedAt.IsZero() && matchAgentFilter(filter, s.TargetID) && s.ClosedAt.Before(before) {
			out = append(out, s.ID)
		}
	}
	slices.Sort(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (idx fakeSessionIndex) DueBefore(ctx context.Context, bl string, before time.Time, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	var out []string
	for _, s := range idx.b.sessions {
		if (bl == "" || s.BusinessLine == bl) && !s.DeleteAt.IsZero() && s.DeleteAt.Before(before) {
			out = append(out, s.ID)
		}
	}
	slices.Sort(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (idx fakeSessionIndex) Delete(ctx context.Context, _, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	delete(idx.b.sessions, id)
	return nil
}

// --- ArtifactMetaStore ---

type fakeArtifactMeta struct{ b *FakeBackend }

func (a fakeArtifactMeta) Create(ctx context.Context, m *storage.ArtifactMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m == nil {
		return storage.ErrInvalid
	}
	a.b.mu.Lock()
	defer a.b.mu.Unlock()
	if a.b.deletedSess[m.SessionID] {
		return storage.ErrGone
	}
	cp := *m
	if cp.PurgeState == "" {
		cp.PurgeState = storage.ArtifactPurgeActive
	}
	a.b.artifacts[cp.ID] = cp
	return nil
}

func (a fakeArtifactMeta) Get(ctx context.Context, sessionID, id string) (*storage.ArtifactMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.b.mu.Lock()
	defer a.b.mu.Unlock()
	m, ok := a.b.artifacts[id]
	if !ok || m.SessionID != sessionID {
		return nil, storage.ErrNotFound
	}
	cp := m
	return &cp, nil
}

func (a fakeArtifactMeta) Lookup(ctx context.Context, id string) (*storage.ArtifactMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.b.mu.Lock()
	defer a.b.mu.Unlock()
	m, ok := a.b.artifacts[id]
	if !ok {
		return nil, storage.ErrNotFound
	}
	cp := m
	return &cp, nil
}

func (a fakeArtifactMeta) List(ctx context.Context, sessionID string) ([]*storage.ArtifactMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.b.mu.Lock()
	defer a.b.mu.Unlock()
	var out []*storage.ArtifactMeta
	for _, m := range a.b.artifacts {
		if m.SessionID == sessionID {
			cp := m
			out = append(out, &cp)
		}
	}
	slices.SortFunc(out, func(x, y *storage.ArtifactMeta) int {
		return cmp.Or(x.CreatedAt.Compare(y.CreatedAt), strings.Compare(x.ID, y.ID))
	})
	return out, nil
}

func (a fakeArtifactMeta) BlockSession(ctx context.Context, sessionID string, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.b.mu.Lock()
	defer a.b.mu.Unlock()
	for id, m := range a.b.artifacts {
		if m.SessionID == sessionID && m.BlockedAt.IsZero() {
			m.BlockedAt = at
			m.PurgeState = "blocked"
			a.b.artifacts[id] = m
		}
	}
	return nil
}

func (a fakeArtifactMeta) Delete(ctx context.Context, sessionID, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.b.mu.Lock()
	defer a.b.mu.Unlock()
	if m, ok := a.b.artifacts[id]; ok && (sessionID == "" || m.SessionID == sessionID) {
		delete(a.b.artifacts, id)
	}
	return nil
}

// --- SnapshotStore ---

type fakeSnapshots struct{ b *FakeBackend }

func copySnapshot(snap *v1.SessionSnapshot) *v1.SessionSnapshot {
	if snap == nil {
		return nil
	}
	return &v1.SessionSnapshot{
		Version:             snap.GetVersion(),
		SessionId:           snap.GetSessionId(),
		Seq:                 snap.GetSeq(),
		Created:             snap.GetCreated(),
		Closed:              snap.GetClosed(),
		Target:              snap.GetTarget(),
		CreatedEnvelope:     snap.GetCreatedEnvelope(),
		CompactedDisclosure: snap.GetCompactedDisclosure(),
		History:             slices.Clone(snap.GetHistory()),
		DelegatedExecId:     snap.GetDelegatedExecId(),
		Executions:          slices.Clone(snap.GetExecutions()),
	}
}

func (s fakeSnapshots) Get(ctx context.Context, sessionID string) (*v1.SessionSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	snap, ok := s.b.snapshots[sessionID]
	if !ok {
		return nil, nil
	}
	return copySnapshot(snap), nil
}

func (s fakeSnapshots) Put(ctx context.Context, snap *v1.SessionSnapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if snap == nil {
		return nil
	}
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	if s.b.deletedSess[snap.GetSessionId()] {
		return storage.ErrGone
	}
	if cur, ok := s.b.snapshots[snap.GetSessionId()]; ok && cur.GetSeq() > snap.GetSeq() {
		return nil
	}
	s.b.snapshots[snap.GetSessionId()] = copySnapshot(snap)
	return nil
}

func (s fakeSnapshots) Delete(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	delete(s.b.snapshots, sessionID)
	return nil
}

// --- DeletionStore on FakeBackend ---

func (b *FakeBackend) ConfirmCreationReplay(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.deletedSess[sessionID] {
		return storage.ErrGone
	}
	b.confirmedCreations[sessionID] = true
	return nil
}

func (b *FakeBackend) WithdrawCreation(ctx context.Context, t *storage.SessionTombstone) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if t == nil {
		return false, storage.ErrInvalid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.confirmedCreations[t.SessionID] || b.deletedSess[t.SessionID] || len(b.logs[t.SessionID]) > 1 {
		return false, nil
	}
	b.deletedSess[t.SessionID] = true
	b.tombstones[t.SessionID] = *t
	return true, nil
}

func (b *FakeBackend) Mark(ctx context.Context, t *storage.SessionTombstone) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if t == nil {
		return false, storage.ErrInvalid
	}
	b.mu.Lock()
	if b.deletedSess[t.SessionID] {
		b.mu.Unlock()
		return false, nil
	}
	b.deletedSess[t.SessionID] = true
	b.tombstones[t.SessionID] = *t
	b.outboxRowID++
	b.outbox = append(b.outbox, fakeOutboxRow{
		rowID: b.outboxRowID,
		envelope: storage.OutboxEnvelope{
			EnvelopeID:        storage.OutboxID(t.SessionID, 0, storage.OutboxSessionDeleted),
			BusinessLine:      t.BusinessLine,
			SessionID:         t.SessionID,
			Kind:              storage.OutboxSessionDeleted,
			Reason:            t.Reason,
			DeletionRequestID: t.RequestID,
		},
	})
	b.mu.Unlock()
	if b.bus != nil {
		_ = b.bus.Publish(ctx, "deletions", t.SessionID)
		_ = b.bus.Publish(ctx, "authority", "ses:"+t.SessionID)
	}
	return true, nil
}

func (b *FakeBackend) Get(ctx context.Context, sessionID string) (*storage.SessionTombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.deletedSess[sessionID] {
		return nil, storage.ErrNotFound
	}
	if t, ok := b.tombstones[sessionID]; ok {
		cp := t
		return &cp, nil
	}
	return &storage.SessionTombstone{SessionID: sessionID}, nil
}

func (b *FakeBackend) Complete(ctx context.Context, sessionID string, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if t, ok := b.tombstones[sessionID]; ok && t.CompletedAt.IsZero() {
		t.CompletedAt = at
		b.tombstones[sessionID] = t
	}
	return nil
}

func (b *FakeBackend) Pending(ctx context.Context, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for sid, t := range b.tombstones {
		if t.CompletedAt.IsZero() {
			out = append(out, sid)
		}
	}
	slices.Sort(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (b *FakeBackend) CreateRequest(ctx context.Context, r *storage.DeletionRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil {
		return storage.ErrInvalid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.delRequests[r.ID] = *r
	return nil
}

func (b *FakeBackend) Request(ctx context.Context, id string) (*storage.DeletionRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	r, ok := b.delRequests[id]
	if !ok {
		return nil, storage.ErrNotFound
	}
	done := 0
	for _, t := range b.tombstones {
		if t.RequestID == id && !t.CompletedAt.IsZero() {
			done++
		}
	}
	r.Completed = done
	cp := r
	return &cp, nil
}

func (b *FakeBackend) MarkEndUser(ctx context.Context, eu *storage.EndUserTombstone) (*storage.EndUserTombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if eu == nil {
		return nil, storage.ErrInvalid
	}
	b.mu.Lock()
	k := b.euKey(eu.BusinessLine, eu.EndUser)
	if cur, ok := b.euTombstones[k]; ok {
		cur.Sessions = slices.Clone(cur.Sessions)
		b.mu.Unlock()
		return &cur, nil
	}
	b.deletedEU[k] = true
	cp := *eu
	cp.Sessions = slices.Clone(cp.Sessions)
	b.euTombstones[k] = cp
	b.mu.Unlock()
	if b.bus != nil && eu.EndUser != "" {
		_ = b.bus.Publish(ctx, "authority", "eu:"+eu.EndUser)
	}
	ret := cp
	return &ret, nil
}

func (b *FakeBackend) GetEndUser(ctx context.Context, businessLine, endUser string) (*storage.EndUserTombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	k := b.euKey(businessLine, endUser)
	if !b.deletedEU[k] {
		return nil, storage.ErrNotFound
	}
	if cur, ok := b.euTombstones[k]; ok {
		cur.Sessions = slices.Clone(cur.Sessions)
		return &cur, nil
	}
	return &storage.EndUserTombstone{BusinessLine: businessLine, EndUser: endUser}, nil
}

func (b *FakeBackend) AddEndUserSessions(ctx context.Context, eu *storage.EndUserTombstone, sids []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if eu == nil {
		return storage.ErrInvalid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	k := b.euKey(eu.BusinessLine, eu.EndUser)
	cur, ok := b.euTombstones[k]
	if !ok {
		return nil
	}
	added := false
	for _, sid := range sids {
		if !slices.Contains(cur.Sessions, sid) {
			cur.Sessions = append(cur.Sessions, sid)
			added = true
		}
	}
	if added {
		cur.Revision++
		cur.CompletedAt = time.Time{}
		cur.ExpiresAt = time.Time{}
		b.euTombstones[k] = cur
	}
	return nil
}

func (b *FakeBackend) SealEndUser(ctx context.Context, eu *storage.EndUserTombstone) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if eu == nil {
		return storage.ErrInvalid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	k := b.euKey(eu.BusinessLine, eu.EndUser)
	if cur, ok := b.euTombstones[k]; ok {
		cur.Sealed = true
		b.euTombstones[k] = cur
	}
	return nil
}

func (b *FakeBackend) PendingEndUsers(ctx context.Context, limit int) ([]*storage.EndUserTombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []*storage.EndUserTombstone
	for _, cur := range b.euTombstones {
		if cur.Sealed && cur.CompletedAt.IsZero() {
			cp := cur
			cp.Sessions = slices.Clone(cp.Sessions)
			out = append(out, &cp)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (b *FakeBackend) CompleteEndUser(ctx context.Context, eu *storage.EndUserTombstone, at, expires time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if eu == nil {
		return storage.ErrInvalid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	k := b.euKey(eu.BusinessLine, eu.EndUser)
	cur, ok := b.euTombstones[k]
	if !ok || !cur.Sealed || cur.Revision != eu.Revision || !cur.CompletedAt.IsZero() {
		return nil
	}
	cur.CompletedAt = at
	cur.ExpiresAt = expires
	b.euTombstones[k] = cur
	return nil
}

func (b *FakeBackend) PruneEndUsers(ctx context.Context, now time.Time, limit int, cleanup func(context.Context, string, string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	var due []storage.EndUserTombstone
	for _, cur := range b.euTombstones {
		if !cur.ExpiresAt.IsZero() && !now.Before(cur.ExpiresAt) {
			due = append(due, cur)
		}
	}
	b.mu.Unlock()
	if limit > 0 && len(due) > limit {
		due = due[:limit]
	}
	for _, cur := range due {
		if cleanup != nil {
			if err := cleanup(ctx, cur.BusinessLine, cur.EndUser); err != nil {
				continue
			}
		}
		b.mu.Lock()
		k := b.euKey(cur.BusinessLine, cur.EndUser)
		delete(b.euTombstones, k)
		delete(b.deletedEU, k)
		b.mu.Unlock()
	}
	return nil
}

// --- EffectBackend, ProposalStore, NodeDirectory, NodeInbox on FakeBackend ---

func cloneEffectReceiptsMap(src map[storage.Key]map[string]storage.EffectReceipt) map[storage.Key]map[string]storage.EffectReceipt {
	if src == nil {
		return nil
	}
	out := make(map[storage.Key]map[string]storage.EffectReceipt, len(src))
	for k, v := range src {
		out[k] = maps.Clone(v)
	}
	return out
}

type fakeEffectBackend struct{ *FakeBackend }

var _ storage.EffectBackend = fakeEffectBackend{}

func (b fakeEffectBackend) Insert(ctx context.Context, row storage.Effect) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.deletedSess[row.SessionID] {
		return storage.ErrGone
	}
	if _, exists := b.effects[row.Key]; exists {
		return storage.ErrConflict
	}
	b.effects[row.Key] = row
	return nil
}

func (b fakeEffectBackend) Get(ctx context.Context, key storage.Key) (storage.Effect, error) {
	if err := ctx.Err(); err != nil {
		return storage.Effect{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	row, ok := b.effects[key]
	if !ok {
		return storage.Effect{}, storage.ErrNotFound
	}
	return row, nil
}

func (b fakeEffectBackend) Update(ctx context.Context, key storage.Key, fn func(*storage.Effect, storage.PutEffectReceipt) error) (storage.Effect, error) {
	if err := ctx.Err(); err != nil {
		return storage.Effect{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.deletedSess[key.SessionID] {
		return storage.Effect{}, storage.ErrGone
	}
	cur, ok := b.effects[key]
	if !ok {
		return storage.Effect{}, storage.ErrNotFound
	}
	next := cur
	staged := maps.Clone(b.effectReceipts[key])
	if err := fn(&next, func(receiptID string, r storage.EffectReceipt, _ time.Time) (bool, error) {
		if prior, exists := staged[receiptID]; exists {
			if prior != r {
				return false, storage.ErrConflict
			}
			return false, nil
		}
		if staged == nil {
			staged = make(map[string]storage.EffectReceipt)
		}
		staged[receiptID] = r
		return true, nil
	}); err != nil {
		return storage.Effect{}, err
	}
	b.effects[key] = next
	if staged != nil {
		b.effectReceipts[key] = staged
	}
	return next, nil
}

func (b fakeEffectBackend) Claim(ctx context.Context, now, leaseUntil time.Time, limit int) ([]storage.Effect, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var due []storage.Effect
	for _, row := range b.effects {
		if row.DispatchStage != storage.EffectDispatchStarted || row.NextReconcileAt.IsZero() ||
			now.Before(row.NextReconcileAt) || now.Before(row.ReconcileLeaseUntil) {
			continue
		}
		due = append(due, row)
	}
	slices.SortFunc(due, func(a, c storage.Effect) int {
		if cmp := a.NextReconcileAt.Compare(c.NextReconcileAt); cmp != 0 {
			return cmp
		}
		if cmp := strings.Compare(a.SessionID, c.SessionID); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.EffectID, c.EffectID)
	})
	if limit > 0 && len(due) > limit {
		due = due[:limit]
	}
	for i := range due {
		due[i].ReconcileClaim++
		due[i].ReconcileLeaseUntil = leaseUntil
		due[i].UpdatedAt = now
		b.effects[due[i].Key] = due[i]
	}
	return due, nil
}

func (b fakeEffectBackend) PeekDue(ctx context.Context, now time.Time) (storage.Key, time.Time, error) {
	if err := ctx.Err(); err != nil {
		return storage.Key{}, time.Time{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var best storage.Effect
	var found bool
	for _, row := range b.effects {
		if row.DispatchStage != storage.EffectDispatchStarted || row.NextReconcileAt.IsZero() ||
			now.Before(row.NextReconcileAt) || now.Before(row.ReconcileLeaseUntil) {
			continue
		}
		if !found || row.NextReconcileAt.Before(best.NextReconcileAt) ||
			(row.NextReconcileAt.Equal(best.NextReconcileAt) && (row.SessionID < best.SessionID || (row.SessionID == best.SessionID && row.EffectID < best.EffectID))) {
			best, found = row, true
		}
	}
	if !found {
		return storage.Key{}, time.Time{}, storage.ErrNotFound
	}
	return best.Key, best.NextReconcileAt, nil
}

func (b fakeEffectBackend) ReconcileStats(ctx context.Context) (storage.EffectReconcileStats, error) {
	if err := ctx.Err(); err != nil {
		return storage.EffectReconcileStats{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var st storage.EffectReconcileStats
	for _, row := range b.effects {
		if row.DispatchStage != storage.EffectDispatchStarted {
			continue
		}
		switch row.OutcomeKnowledge {
		case storage.EffectPending:
			st.Pending++
			if !row.DispatchedAt.IsZero() && (st.Oldest.IsZero() || row.DispatchedAt.Before(st.Oldest)) {
				st.Oldest = row.DispatchedAt
			}
		case storage.EffectUnknown:
			st.Unknown++
		}
	}
	return st, nil
}

func (b fakeEffectBackend) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for k := range b.effects {
		if k.SessionID == sessionID {
			return true, nil
		}
	}
	return false, nil
}

func (b fakeEffectBackend) DeleteSession(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for k := range b.effects {
		if k.SessionID == sessionID {
			delete(b.effects, k)
			delete(b.effectReceipts, k)
		}
	}
	return nil
}

type fakeProposalStore struct{ *FakeBackend }

var _ storage.ProposalStore = fakeProposalStore{}

func (b fakeProposalStore) PutProposalReceipt(ctx context.Context, rec storage.ProposalReceipt) (storage.ProposalReceipt, error) {
	if err := ctx.Err(); err != nil {
		return storage.ProposalReceipt{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.deletedSess[rec.SessionID] {
		return storage.ProposalReceipt{}, storage.ErrGone
	}
	k := b.effKey(rec.SessionID, rec.ProposalID)
	if prior, ok := b.proposals[k]; ok {
		if prior.ProposalDigest != rec.ProposalDigest {
			return storage.ProposalReceipt{}, storage.ErrConflict
		}
		cp := prior
		cp.ResultJSON = bytes.Clone(prior.ResultJSON)
		return cp, nil
	}
	cp := rec
	cp.ResultJSON = bytes.Clone(rec.ResultJSON)
	b.proposals[k] = cp
	return cp, nil
}

func (b fakeProposalStore) GetProposalReceipt(ctx context.Context, sessionID, proposalID string) (storage.ProposalReceipt, error) {
	if err := ctx.Err(); err != nil {
		return storage.ProposalReceipt{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.proposals[b.effKey(sessionID, proposalID)]
	if !ok {
		return storage.ProposalReceipt{}, storage.ErrNotFound
	}
	cp := rec
	cp.ResultJSON = bytes.Clone(rec.ResultJSON)
	return cp, nil
}

func (b fakeProposalStore) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	prefix := sessionID + "\x00"
	for k := range b.proposals {
		if strings.HasPrefix(k, prefix) {
			return true, nil
		}
	}
	return false, nil
}

func (b fakeProposalStore) DeleteSession(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	prefix := sessionID + "\x00"
	for k := range b.proposals {
		if strings.HasPrefix(k, prefix) {
			delete(b.proposals, k)
		}
	}
	return nil
}

type fakeNodeDir struct{ *FakeBackend }

var _ storage.NodeDirectory = fakeNodeDir{}

func (b fakeNodeDir) Register(ctx context.Context, info storage.NodeInfo) (string, uint64, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	key := [2]string{info.Scope.EndUser, info.NodeID}
	if old := b.nodes[key]; old != nil && old.Scope != info.Scope {
		return "", 0, storage.ErrConflict
	}
	base := strings.TrimSpace(info.Label)
	if base == "" {
		base = "device"
	}
	label := base
	for n := 2; ; n++ {
		taken := false
		for k, existing := range b.nodes {
			if k != key && existing.Scope == info.Scope && existing.Label == label {
				taken = true
				break
			}
		}
		if !taken {
			break
		}
		label = fmt.Sprintf("%s-%d", base, n)
	}
	cp := info
	cp.Label = label
	cp.Online = true
	cp.LastSeen = b.nowFn()
	cp.Capabilities = slices.Clone(info.Capabilities)
	b.nodes[key] = &cp
	b.nodeGens[key]++
	return label, b.nodeGens[key], nil
}

func (b fakeNodeDir) SetOffline(ctx context.Context, endUser, nodeID string, gen uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	key := [2]string{endUser, nodeID}
	n, ok := b.nodes[key]
	if !ok {
		return storage.ErrNodeNotFound
	}
	if b.nodeGens[key] == gen {
		n.Online = false
		n.LastSeen = b.nowFn()
	}
	return nil
}

func (b fakeNodeDir) Get(ctx context.Context, endUser, nodeID string) (*storage.NodeInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	n, ok := b.nodes[[2]string{endUser, nodeID}]
	if !ok {
		return nil, storage.ErrNodeNotFound
	}
	cp := *n
	cp.Capabilities = slices.Clone(n.Capabilities)
	return &cp, nil
}

func (b fakeNodeDir) List(ctx context.Context, scope storage.NodeScope) ([]*storage.NodeInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []*storage.NodeInfo
	for _, n := range b.nodes {
		if n.Scope == scope {
			cp := *n
			cp.Capabilities = slices.Clone(n.Capabilities)
			out = append(out, &cp)
		}
	}
	slices.SortFunc(out, func(a, c *storage.NodeInfo) int { return strings.Compare(a.Label, c.Label) })
	return out, nil
}

func (b fakeNodeDir) DeleteScope(ctx context.Context, scope storage.NodeScope) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var ids []string
	for k, n := range b.nodes {
		if n.Scope == scope {
			ids = append(ids, n.NodeID)
			delete(b.nodes, k)
			delete(b.nodeGens, k)
			delete(b.inbox, k)
			delete(b.inboxVers, k)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

type fakeNodeInbox struct{ *FakeBackend }

var _ storage.NodeInbox = fakeNodeInbox{}

func fakeItemCallSession(item *v1.InboxItem) (string, string) {
	switch x := item.GetItem().(type) {
	case *v1.InboxItem_Invoke:
		inv := x.Invoke
		if d := inv.GetDispatch(); d != nil {
			return inv.GetCallId(), d.GetCommand().GetSessionId()
		}
		return inv.GetCallId(), inv.GetSessionId()
	case *v1.InboxItem_ForgetSession:
		sid := x.ForgetSession.GetSessionId()
		return "forget:" + sid, sid
	default:
		return "", ""
	}
}

func (b fakeNodeInbox) notifyLocked(key [2]string) {
	b.inboxVers[key]++
	for _, ch := range b.inboxWaiters[key] {
		close(ch)
	}
	delete(b.inboxWaiters, key)
}

func (b fakeNodeInbox) PutItem(ctx context.Context, endUser, nodeID string, item *v1.InboxItem) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	callID, _ := fakeItemCallSession(item)
	if callID == "" {
		return storage.ErrInvalid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	key := [2]string{endUser, nodeID}
	items := b.inbox[key]
	for i, existing := range items {
		ec, _ := fakeItemCallSession(existing)
		if ec == callID {
			items[i] = item
			b.inbox[key] = items
			b.notifyLocked(key)
			return nil
		}
	}
	b.inbox[key] = append(items, item)
	b.notifyLocked(key)
	return nil
}

func (b fakeNodeInbox) PendingItems(ctx context.Context, endUser, nodeID string) ([]*v1.InboxItem, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	key := [2]string{endUser, nodeID}
	return slices.Clone(b.inbox[key]), b.inboxVers[key], nil
}

func (b fakeNodeInbox) Put(ctx context.Context, endUser, nodeID string, inv *v1.DispatchInvoke) error {
	return b.PutItem(ctx, endUser, nodeID, &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: inv}})
}

func (b fakeNodeInbox) Remove(ctx context.Context, endUser, nodeID, callID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	key := [2]string{endUser, nodeID}
	items := b.inbox[key]
	out := items[:0]
	removed := false
	for _, it := range items {
		ec, _ := fakeItemCallSession(it)
		if ec == callID {
			removed = true
			continue
		}
		out = append(out, it)
	}
	if removed {
		if len(out) == 0 {
			delete(b.inbox, key)
		} else {
			b.inbox[key] = out
		}
		b.notifyLocked(key)
	}
	return nil
}

func (b fakeNodeInbox) RemoveAndDropEmptyVersion(ctx context.Context, endUser, nodeID, callID string) error {
	if err := b.Remove(ctx, endUser, nodeID, callID); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	key := [2]string{endUser, nodeID}
	if len(b.inbox[key]) == 0 {
		delete(b.inboxVers, key)
	}
	return nil
}

func (b fakeNodeInbox) RemoveSession(ctx context.Context, endUser, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for key, items := range b.inbox {
		if endUser != "" && key[0] != endUser {
			continue
		}
		out := items[:0]
		removed := false
		for _, it := range items {
			_, sid := fakeItemCallSession(it)
			if sid == sessionID {
				removed = true
				continue
			}
			out = append(out, it)
		}
		if removed {
			if len(out) == 0 {
				delete(b.inbox, key)
			} else {
				b.inbox[key] = out
			}
			b.notifyLocked(key)
		}
	}
	return nil
}

func (b fakeNodeInbox) Pending(ctx context.Context, endUser, nodeID string) ([]*v1.DispatchInvoke, uint64, error) {
	items, ver, err := b.PendingItems(ctx, endUser, nodeID)
	if err != nil {
		return nil, 0, err
	}
	out := make([]*v1.DispatchInvoke, 0, len(items))
	for _, it := range items {
		inv := it.GetInvoke()
		if inv == nil || inv.GetDispatch() != nil {
			return nil, 0, storage.ErrNodeUnsupportedPayload
		}
		out = append(out, inv)
	}
	return out, ver, nil
}

func (b fakeNodeInbox) Wait(ctx context.Context, endUser, nodeID string, version uint64) error {
	b.mu.Lock()
	key := [2]string{endUser, nodeID}
	if b.inboxVers[key] != version {
		b.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	b.inboxWaiters[key] = append(b.inboxWaiters[key], ch)
	b.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// --- OutboxMaintainer on fakeOutbox ---

func (o fakeOutbox) Maintain(ctx context.Context, _ func() time.Time, _ int) error {
	return ctx.Err()
}

func (o fakeOutbox) Stats(ctx context.Context) (storage.OutboxStats, error) {
	if err := ctx.Err(); err != nil {
		return storage.OutboxStats{}, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return storage.OutboxStats{Rows: int64(len(o.outbox))}, nil
}

// --- InputIndexStore on FakeBackend ---

type fakeInputIndex struct{ b *FakeBackend }

func (b *FakeBackend) applyInputEventLocked(sid string, seq uint64, e *v1.Event) {
	st := b.inputState[sid]
	st.IndexedThroughSeq = seq
	if e.GetTime() != nil {
		st.UpdatedAt = e.GetTime().AsTime()
	}
	m := e.GetInputAccepted()
	if m != nil {
		if !m.GetSteered() {
			st.CurrentExecID, st.CurrentExecSeq = m.GetExecId(), seq
		}
		if m.GetFromCall() == "" && m.GetInputId() != "" {
			kind := "requested"
			if m.GetSteered() {
				kind = "steered"
			}
			hit := storage.InputAcceptance{
				SessionID:   sid,
				InputID:     m.GetInputId(),
				EventID:     e.GetId(),
				ExecID:      m.GetExecId(),
				Kind:        kind,
				AcceptedSeq: seq,
				CreatedAt:   st.UpdatedAt,
			}
			if hit.ExecID == st.CurrentExecID {
				hit.CausalRootSeq = st.CurrentExecSeq
			}
			b.inputRows[sid] = append(b.inputRows[sid], hit)
		}
	}
	b.inputState[sid] = st
}

func (b *FakeBackend) indexInputLocked(sid string, after uint64, events []*v1.Event) error {
	st := b.inputState[sid]
	if after > st.IndexedThroughSeq {
		return storage.ErrGap
	}
	for i, e := range events {
		seq := after + uint64(i) + 1
		if seq <= st.IndexedThroughSeq {
			continue
		}
		b.applyInputEventLocked(sid, seq, e)
		st = b.inputState[sid]
	}
	return nil
}

func (idx fakeInputIndex) IndexAppend(ctx context.Context, sid string, expectedSeq uint64, events []*v1.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	if expectedSeq > idx.b.inputState[sid].IndexedThroughSeq {
		return nil // cold index waits for explicit backfill
	}
	return idx.b.indexInputLocked(sid, expectedSeq, events)
}

func (idx fakeInputIndex) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for i, e := range events {
		if e.GetSessionId() != sid || e.GetSeq() != after+uint64(i)+1 {
			return storage.ErrGap
		}
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	return idx.b.indexInputLocked(sid, after, events)
}

func (idx fakeInputIndex) Lookup(ctx context.Context, sid, inputID string, throughSeq uint64) ([]storage.InputAcceptance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	if idx.b.inputState[sid].IndexedThroughSeq < throughSeq {
		return nil, storage.ErrNotReady
	}
	var out []storage.InputAcceptance
	for _, r := range idx.b.inputRows[sid] {
		if r.InputID == inputID && r.AcceptedSeq <= throughSeq {
			out = append(out, r)
			if len(out) == 2 {
				break
			}
		}
	}
	return out, nil
}

func (idx fakeInputIndex) State(ctx context.Context, sid string) (storage.InputIndexState, error) {
	if err := ctx.Err(); err != nil {
		return storage.InputIndexState{}, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	return idx.b.inputState[sid], nil
}

func (idx fakeInputIndex) DeleteSession(ctx context.Context, sid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	delete(idx.b.inputState, sid)
	delete(idx.b.inputRows, sid)
	return nil
}

func (idx fakeInputIndex) HasSession(ctx context.Context, sid string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	_, ok := idx.b.inputState[sid]
	return ok || len(idx.b.inputRows[sid]) > 0, nil
}

// --- InteractionIndexStore on FakeBackend ---

type fakeInteractionIndex struct{ b *FakeBackend }

func (b *FakeBackend) applyInteractionEventLocked(sid string, seq uint64, e *v1.Event) {
	if b.interRows[sid] == nil {
		b.interRows[sid] = make(map[string]storage.InteractionRecord)
	}
	if b.interRuns[sid] == nil {
		b.interRuns[sid] = make(map[string]string)
	}
	switch p := e.GetPayload().(type) {
	case *v1.Event_ExecutionStarted:
		m := p.ExecutionStarted
		src := m.GetParentExecId()
		if src == "" {
			src = m.GetExecId()
		}
		b.interRuns[sid][m.GetExecId()] = src
	case *v1.Event_InteractionOpened:
		m := p.InteractionOpened
		row := storage.InteractionRecord{
			ID:             m.GetInteractionId(),
			ExecID:         m.GetExecId(),
			Kind:           m.GetKind(),
			SourceExecID:   b.interRuns[sid][m.GetExecId()],
			Version:        m.GetVersion(),
			ResponderScope: slices.Clone(m.GetResponderScope()),
			OpenedSeq:      seq,
		}
		if row.SourceExecID == "" {
			row.SourceExecID = row.ExecID
		}
		if m.GetDeadline() != nil {
			row.Deadline = m.GetDeadline().AsTime()
		}
		b.interRows[sid][row.ID] = row
	case *v1.Event_InteractionResponded:
		m := p.InteractionResponded
		if row, ok := b.interRows[sid][m.GetInteractionId()]; ok && row.RespondedSeq == 0 {
			row.RespondedSeq = seq
			row.ResponseID = m.GetResponseId()
			row.ResponseDigest = m.GetResponseSha256()
			b.interRows[sid][row.ID] = row
		}
	case *v1.Event_EffectCancelRequested:
		id := p.EffectCancelRequested.GetEffectId()
		if row, ok := b.interRows[sid][id]; ok && row.InvalidatedSeq == 0 {
			row.InvalidatedSeq = seq
			b.interRows[sid][id] = row
		}
	case *v1.Event_InputAccepted:
		if old := p.InputAccepted.GetRedoOf(); old != "" {
			for id, row := range b.interRows[sid] {
				if row.SourceExecID == old && row.InvalidatedSeq == 0 {
					row.InvalidatedSeq = seq
					b.interRows[sid][id] = row
				}
			}
		}
	case *v1.Event_SessionClosed:
		for id, row := range b.interRows[sid] {
			if row.InvalidatedSeq == 0 {
				row.InvalidatedSeq = seq
				b.interRows[sid][id] = row
			}
		}
	}
	b.interWatermark[sid] = seq
}

func (b *FakeBackend) indexInteractionsLocked(sid string, after uint64, events []*v1.Event) error {
	wm := b.interWatermark[sid]
	if after > wm {
		return storage.ErrGap
	}
	for i, e := range events {
		seq := after + uint64(i) + 1
		if seq <= wm {
			continue
		}
		b.applyInteractionEventLocked(sid, seq, e)
		wm = b.interWatermark[sid]
	}
	return nil
}

func (idx fakeInteractionIndex) Lookup(ctx context.Context, sid, id string, through uint64) (storage.InteractionRecord, error) {
	if err := ctx.Err(); err != nil {
		return storage.InteractionRecord{}, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	if idx.b.interWatermark[sid] < through {
		return storage.InteractionRecord{}, storage.ErrNotReady
	}
	if id == "" {
		return storage.InteractionRecord{}, nil
	}
	row, ok := idx.b.interRows[sid][id]
	if !ok || row.OpenedSeq > through {
		return storage.InteractionRecord{}, nil
	}
	if row.RespondedSeq > through {
		row.RespondedSeq, row.ResponseID, row.ResponseDigest = 0, "", ""
	}
	if row.InvalidatedSeq > through {
		row.InvalidatedSeq = 0
	}
	row.ResponderScope = slices.Clone(row.ResponderScope)
	return row, nil
}

func (idx fakeInteractionIndex) Watermark(ctx context.Context, sid string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	return idx.b.interWatermark[sid], nil
}

func (idx fakeInteractionIndex) IndexAppend(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	if after > idx.b.interWatermark[sid] {
		return nil
	}
	return idx.b.indexInteractionsLocked(sid, after, events)
}

func (idx fakeInteractionIndex) BackfillPage(ctx context.Context, sid string, after uint64, events []*v1.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for i, e := range events {
		if e.GetSessionId() != sid || e.GetSeq() != after+uint64(i)+1 {
			return storage.ErrGap
		}
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	return idx.b.indexInteractionsLocked(sid, after, events)
}

func (idx fakeInteractionIndex) DeleteSession(ctx context.Context, sid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	delete(idx.b.interWatermark, sid)
	delete(idx.b.interRows, sid)
	delete(idx.b.interRuns, sid)
	return nil
}

func (idx fakeInteractionIndex) HasSession(ctx context.Context, sid string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	idx.b.mu.Lock()
	defer idx.b.mu.Unlock()
	_, ok := idx.b.interWatermark[sid]
	return ok || len(idx.b.interRows[sid]) > 0, nil
}

// ensure unused import avoided if maps isn't used elsewhere in this file.
var _ = maps.Clone[map[string]int]
