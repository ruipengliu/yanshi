package memstore

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type eventLog struct{ e *Engine }
type wakingLog struct{ e *Engine }
type archiveStore struct{ e *Engine }

var (
	_ storage.EventLog         = eventLog{}
	_ storage.ProjectionLoader = eventLog{}
	_ storage.LiveHeadReader   = eventLog{}
	_ storage.WakingLog        = wakingLog{}
	_ storage.ArchiveStore     = archiveStore{}
)

// HeadHint returns the current in-memory log head sequence for sessionID.
func (l eventLog) HeadHint(sessionID string) (uint64, bool) {
	l.e.mu.Lock()
	defer l.e.mu.Unlock()
	s := l.e.logs[sessionID]
	if s == nil {
		return 0, false
	}
	return s.baseSeq + uint64(len(s.events)), true
}

func (l eventLog) Append(ctx context.Context, scope storage.Scope, expectedSeq uint64, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	return l.e.append(ctx, scope, expectedSeq, nil, envelopes, events...)
}

func (w wakingLog) AppendAndEnqueue(ctx context.Context, scope storage.Scope, expectedSeq uint64, wake storage.Wake, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	if err := wake.Validate(); err != nil {
		return 0, fmt.Errorf("%w: %w", storage.ErrInvalid, err)
	}
	return w.e.append(ctx, scope, expectedSeq, &wake, envelopes, events...)
}

func (e *Engine) append(ctx context.Context, scope storage.Scope, expectedSeq uint64, wake *storage.Wake, envelopes []storage.OutboxEnvelope, events ...*v1.Event) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := scope.Validate(); err != nil {
		return 0, err
	}
	if len(events) == 0 {
		return 0, fmt.Errorf("%w: empty append", storage.ErrInvalid)
	}
	clones := make([]*v1.Event, len(events))
	for i, ev := range events {
		cp, err := v1.CloneEvent(ev)
		if err != nil {
			return 0, err
		}
		cp.SessionId = scope.SessionID
		cp.Seq = expectedSeq + uint64(i) + 1
		clones[i] = cp
	}
	_, unlock := e.lockSessionCtx(ctx, scope.SessionID)

	e.mu.Lock()
	if err := errIfClosed(e.closed); err != nil {
		e.mu.Unlock()
		unlock()
		return 0, err
	}
	head, lines, compact, err := e.appendLocked(scope, expectedSeq, wake, envelopes, clones)
	e.mu.Unlock()
	unlock()
	if err != nil {
		return 0, err
	}
	compact.run()
	for i, ev := range events {
		ev.SessionId = scope.SessionID
		ev.Seq = expectedSeq + uint64(i) + 1
	}
	e.notify(eventbus.TopicEvents, eventbus.EventTopicKey(scope.SessionID))
	if wake != nil {
		e.notify(eventbus.TopicWork, "sessions")
	}
	if len(lines) > 0 {
		e.notify(eventbus.TopicOutbox, "")
	}
	return head, nil
}

func (e *Engine) appendLocked(scope storage.Scope, expectedSeq uint64, wake *storage.Wake, envelopes []storage.OutboxEnvelope, clones []*v1.Event) (uint64, map[string]bool, pendingCompaction, error) {
	if e.blockedLocked(scope) {
		return 0, nil, pendingCompaction{}, storage.ErrGone
	}
	if err := e.validateEnvelopesLocked(scope, expectedSeq, len(clones), envelopes); err != nil {
		return 0, nil, pendingCompaction{}, err
	}
	var head uint64
	if s := e.logs[scope.SessionID]; s != nil {
		head = s.baseSeq + uint64(len(s.events))
	}
	if head != expectedSeq {
		return 0, nil, pendingCompaction{}, storage.ErrConflict
	}
	if expectedSeq > 0 && storage.InteractionRequiresWatermark(clones) && e.interWatermark[scope.SessionID] != expectedSeq {
		return 0, nil, pendingCompaction{}, storage.ErrNotReady
	}
	if wake != nil {
		if err := e.checkAdmissionLocked(e.queue, scope.SessionID, *wake); err != nil {
			return 0, nil, pendingCompaction{}, err
		}
	}
	if err := e.persistAppendLocked(scope, expectedSeq, wake, envelopes, clones); err != nil {
		return 0, nil, pendingCompaction{}, err
	}
	newHead := e.applyAppendLocked(scope, expectedSeq, wake, envelopes, clones)
	return newHead, e.lastOutboxLines(envelopes), e.prepareCompactLocked(), nil
}

func (e *Engine) applyAppendLocked(scope storage.Scope, expectedSeq uint64, wake *storage.Wake, envelopes []storage.OutboxEnvelope, clones []*v1.Event) uint64 {
	txID := e.allocTxIDLocked()
	s := e.streamLocked(scope.SessionID)
	s.events = append(s.events, clones...)
	for range clones {
		s.txIDs = append(s.txIDs, txID)
	}
	newHead := s.baseSeq + uint64(len(s.events))
	if newHead > 1 {
		e.confirmedCreations[scope.SessionID] = true
	}
	close(s.changed)
	s.changed = make(chan struct{})
	e.indexAppendLocked(scope.SessionID, expectedSeq, clones)
	lines := e.appendOutboxLocked(envelopes, txID)
	if len(lines) > 0 {
		e.notifyOutboxLinesLocked(lines)
	}
	if wake != nil {
		e.enqueueLocked(e.queue, scope.SessionID, *wake, newHead)
	}
	return newHead
}

func (e *Engine) lastOutboxLines(envelopes []storage.OutboxEnvelope) map[string]bool {
	if len(envelopes) == 0 {
		return nil
	}
	lines := make(map[string]bool, len(envelopes))
	for _, env := range envelopes {
		lines[env.BusinessLine] = true
	}
	return lines
}

func (l eventLog) Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v1.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.e.mu.Lock()
	defer l.e.mu.Unlock()
	s := l.e.logs[sessionID]
	if s == nil || len(s.events) == 0 {
		return nil, nil
	}
	var start int
	if after > s.baseSeq {
		delta := after - s.baseSeq
		if delta >= uint64(len(s.events)) {
			return nil, nil
		}
		start = int(delta) //nolint:gosec // bounded by len(s.events) above
	}
	if start >= len(s.events) {
		return nil, nil
	}
	end := len(s.events)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	out := make([]*v1.Event, end-start)
	for i, ev := range s.events[start:end] {
		cp, err := v1.CloneEvent(ev)
		if err != nil {
			return nil, err
		}
		out[i] = cp
	}
	return out, nil
}

func (l eventLog) Wait(ctx context.Context, sessionID string, after uint64) (uint64, error) {
	for {
		l.e.mu.Lock()
		s := l.e.streamLocked(sessionID)
		head := s.baseSeq + uint64(len(s.events))
		ch := s.changed
		l.e.mu.Unlock()
		if head > after {
			return head, nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return head, ctx.Err()
		}
	}
}

func (l eventLog) Delete(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, unlock := l.e.lockSessionCtx(ctx, sessionID)
	l.e.mu.Lock()
	if err := l.e.persistLocked(walOpDeleteLog, sessionID); err != nil {
		l.e.mu.Unlock()
		unlock()
		return err
	}
	delete(l.e.logs, sessionID)
	compact := l.e.prepareCompactLocked()
	l.e.mu.Unlock()
	unlock()
	compact.run()
	return nil
}

// ReadCreations returns seq=1 SessionCreated events aligned with ids (nil for empty logs).
// Returns storage.ErrGap when a session's prefix has been pruned so callers hydrate from archive.
func (l eventLog) ReadCreations(ctx context.Context, ids []string) ([]*v1.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.e.mu.Lock()
	defer l.e.mu.Unlock()
	out := make([]*v1.Event, len(ids))
	for i, sid := range ids {
		s := l.e.logs[sid]
		if s == nil || len(s.events) == 0 {
			continue
		}
		if s.baseSeq > 0 {
			return nil, storage.ErrGap
		}
		cp, err := v1.CloneEvent(s.events[0])
		if err != nil {
			return nil, err
		}
		out[i] = cp
	}
	return out, nil
}

func (l eventLog) InputIndex() storage.InputIndexStore { return inputIndexStore(l) }

func (l eventLog) InteractionIndex() storage.InteractionIndexStore {
	return interactionIndexStore(l)
}

func (l eventLog) LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (storage.LogProjection, error) {
	if err := ctx.Err(); err != nil {
		return storage.LogProjection{}, err
	}
	l.e.mu.Lock()
	defer l.e.mu.Unlock()
	return l.e.loadProjectionLocked(sessionID, includeSnapshot, skipIfDeleted)
}

func (e *Engine) loadProjectionLocked(sessionID string, includeSnapshot, skipIfDeleted bool) (storage.LogProjection, error) {
	_, sesDeleted := e.tombstones[sessionID]
	if sesDeleted && skipIfDeleted {
		return storage.LogProjection{Visibility: storage.Visibility{Deleted: true}}, nil
	}
	bl, eu := e.resolveOwnerLocked(sessionID)
	live := storage.Scope{SessionID: sessionID}
	if !sesDeleted && bl != "" && eu != "" {
		if _, euDel := e.euTombstones[[2]string{bl, eu}]; !euDel {
			live.BusinessLine, live.EndUser = bl, eu
		}
	}
	var snap *v1.SessionSnapshot
	after := uint64(0)
	if includeSnapshot {
		if row, ok := e.snapshots[sessionID]; ok {
			if dec, err := v1.UnmarshalSnapshot(row.data); err == nil && dec.GetSeq() > 0 {
				snap = dec
				after = dec.GetSeq() - 1
			}
		}
	}
	s := e.logs[sessionID]
	if s == nil || len(s.events) == 0 {
		if snap != nil {
			// Snapshot anchor is missing from hot log; fall back to full log replay.
			return e.loadProjectionLocked(sessionID, false, skipIfDeleted)
		}
		return storage.LogProjection{Visibility: storage.Visibility{Deleted: sesDeleted, Live: live}}, nil
	}
	if snap != nil && (snap.GetCreated() == nil || after < s.baseSeq || after >= s.baseSeq+uint64(len(s.events))) {
		return e.loadProjectionLocked(sessionID, false, skipIfDeleted)
	}
	if snap == nil && s.baseSeq > 0 {
		// Hot prefix has been pruned by sealed archive and no usable snapshot is present;
		// signal ErrInvalidPage so session.Store hydrates from the cold archive.
		return storage.LogProjection{}, storage.ErrInvalidPage
	}
	var start int
	if after > s.baseSeq {
		delta := after - s.baseSeq
		if delta >= uint64(len(s.events)) {
			start = len(s.events)
		} else {
			start = int(delta) //nolint:gosec // bounded by len(s.events) above
		}
	}
	var events []*v1.Event
	if start < len(s.events) {
		events = make([]*v1.Event, len(s.events)-start)
		for i, ev := range s.events[start:] {
			cp, err := v1.CloneEvent(ev)
			if err != nil {
				return storage.LogProjection{}, err
			}
			events[i] = cp
		}
	}
	if snap != nil {
		if len(events) == 0 || events[0].GetSeq() != snap.GetSeq() || events[0].GetSessionId() != sessionID {
			return e.loadProjectionLocked(sessionID, false, skipIfDeleted)
		}
		events = events[1:]
	}
	return storage.LogProjection{
		Snapshot:   snap,
		Events:     events,
		Visibility: storage.Visibility{Deleted: sesDeleted, Live: live},
	}, nil
}

func (l eventLog) SyncProjection(ctx context.Context, scope storage.Scope, afterSeq uint64) (storage.LogProjectionDelta, error) {
	if err := ctx.Err(); err != nil {
		return storage.LogProjectionDelta{}, err
	}
	l.e.mu.Lock()
	defer l.e.mu.Unlock()
	return l.e.syncProjectionLocked(scope, afterSeq)
}

func (e *Engine) syncProjectionLocked(scope storage.Scope, afterSeq uint64) (storage.LogProjectionDelta, error) {
	if e.blockedLocked(scope) {
		return storage.LogProjectionDelta{Deleted: true}, nil
	}
	snapSeq := uint64(0)
	if row, ok := e.snapshots[scope.SessionID]; ok {
		snapSeq = row.seq
	}
	s := e.logs[scope.SessionID]
	if s == nil || len(s.events) == 0 {
		return storage.LogProjectionDelta{SnapshotSeq: snapSeq, AnchorOK: afterSeq == 0}, nil
	}
	if afterSeq == 0 || afterSeq <= s.baseSeq || afterSeq > s.baseSeq+uint64(len(s.events)) {
		return storage.LogProjectionDelta{SnapshotSeq: snapSeq, AnchorOK: false}, nil
	}
	delta := afterSeq - s.baseSeq
	if delta > uint64(len(s.events)) {
		return storage.LogProjectionDelta{SnapshotSeq: snapSeq, AnchorOK: false}, nil
	}
	start := int(delta) //nolint:gosec // bounded by len(s.events) above
	events := make([]*v1.Event, len(s.events)-start)
	for i, ev := range s.events[start:] {
		cp, err := v1.CloneEvent(ev)
		if err != nil {
			return storage.LogProjectionDelta{}, err
		}
		events[i] = cp
	}
	return storage.LogProjectionDelta{Events: events, SnapshotSeq: snapSeq, AnchorOK: true}, nil
}

func (l eventLog) CheckLiveHead(ctx context.Context, scope storage.Scope, expected uint64) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	l.e.mu.Lock()
	defer l.e.mu.Unlock()
	if e := l.e; e.blockedLocked(scope) {
		return true, nil
	}
	s := l.e.logs[scope.SessionID]
	var head uint64
	if s != nil {
		head = s.baseSeq + uint64(len(s.events))
	}
	if head != expected {
		return false, storage.ErrConflict
	}
	return false, nil
}

// --- ArchiveStore (multi-segment cold archive + crash-safe ArchiveObject lifecycle ledger) ---

func (a archiveStore) GetManifest(ctx context.Context, sessionID string) (storage.ArchiveManifest, bool, error) {
	if err := ctx.Err(); err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	m := storage.ArchiveManifest{
		SessionID:      sessionID,
		SafeThroughSeq: a.e.safeArchiveThroughSeqLocked(sessionID),
	}
	segs := a.e.archives[sessionID]
	if len(segs) > 0 {
		m.Segments = slices.Clone(segs)
		m.ArchivedThroughSeq = segs[len(segs)-1].ToSeq
	}
	for _, obj := range a.e.archiveObjects {
		if obj.SessionID == sessionID {
			m.Objects = append(m.Objects, obj)
		}
	}
	slices.SortFunc(m.Objects, func(x, y storage.ArchiveObject) int {
		return strings.Compare(x.BlobKey, y.BlobKey)
	})
	return m, len(segs) > 0, nil
}

func (a archiveStore) StageArchiveObject(ctx context.Context, sessionID, blobKey string, now, expiresAt time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sessionID == "" || blobKey == "" || now.IsZero() || expiresAt.IsZero() || expiresAt.Before(now) {
		return fmt.Errorf("%w: invalid archive object stage arguments", storage.ErrInvalid)
	}
	_, unlock := a.e.lockSessionCtx(ctx, sessionID)
	a.e.mu.Lock()
	if a.e.blockedLocked(storage.Scope{SessionID: sessionID}) {
		a.e.mu.Unlock()
		unlock()
		return storage.ErrGone
	}
	if _, exists := a.e.archiveObjects[blobKey]; exists {
		a.e.mu.Unlock()
		unlock()
		return storage.ErrConflict
	}
	obj := storage.ArchiveObject{
		BlobKey:   blobKey,
		SessionID: sessionID,
		State:     storage.ArchiveObjectStaging,
		ExpiresAt: expiresAt.UTC(),
		CreatedAt: now.UTC(),
		UpdatedAt: now.UTC(),
	}
	if err := a.e.persistLocked(walOpStageArchive, obj); err != nil {
		a.e.mu.Unlock()
		unlock()
		return err
	}
	a.e.archiveObjects[blobKey] = obj
	compact := a.e.prepareCompactLocked()
	a.e.mu.Unlock()
	unlock()
	compact.run()
	return nil
}

func (a archiveStore) CommitStagedArchiveAndPrune(ctx context.Context, sessionID string, seg storage.ArchiveSegment, anchorSnapshot *v1.SessionSnapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sessionID == "" || seg.FromSeq == 0 || seg.ToSeq < seg.FromSeq || seg.BlobKey == "" || seg.SHA256 == "" || seg.SizeBytes <= 0 ||
		anchorSnapshot == nil || anchorSnapshot.GetSessionId() != sessionID || anchorSnapshot.GetSeq() < seg.ToSeq {
		return fmt.Errorf("%w: invalid archive segment or anchor snapshot", storage.ErrInvalid)
	}
	snapBytes, err := v1.MarshalSnapshot(anchorSnapshot)
	if err != nil {
		return err
	}
	_, unlock := a.e.lockSessionCtx(ctx, sessionID)
	a.e.mu.Lock()
	if a.e.blockedLocked(storage.Scope{SessionID: sessionID}) {
		a.e.mu.Unlock()
		unlock()
		return storage.ErrGone
	}
	existing, ok := a.e.archiveObjects[seg.BlobKey]
	if !ok || existing.SessionID != sessionID || existing.State != storage.ArchiveObjectStaging {
		a.e.mu.Unlock()
		unlock()
		return fmt.Errorf("%w: staged archive object missing, fenced, or mismatched", storage.ErrConflict)
	}
	s := a.e.logs[sessionID]
	if s == nil {
		a.e.mu.Unlock()
		unlock()
		return storage.ErrNotFound
	}
	head := s.baseSeq + uint64(len(s.events))
	var prevThrough uint64
	if segs := a.e.archives[sessionID]; len(segs) > 0 {
		prevThrough = segs[len(segs)-1].ToSeq
	}
	if seg.FromSeq != prevThrough+1 || seg.ToSeq <= s.baseSeq || seg.ToSeq > head ||
		anchorSnapshot.GetSeq() <= s.baseSeq || anchorSnapshot.GetSeq() > head {
		a.e.mu.Unlock()
		unlock()
		return fmt.Errorf("%w: archive segment [%d..%d] or anchor %d invalid for prev=%d hot=(%d, %d]",
			storage.ErrConflict, seg.FromSeq, seg.ToSeq, anchorSnapshot.GetSeq(), prevThrough, s.baseSeq, head)
	}
	if safeSeq := a.e.safeArchiveThroughSeqLocked(sessionID); seg.ToSeq > safeSeq {
		a.e.mu.Unlock()
		unlock()
		return fmt.Errorf("%w: archive seq %d exceeds outbox watermark %d", storage.ErrNotReady, seg.ToSeq, safeSeq)
	}
	if err := a.e.persistLocked(walOpCommitArchive, walCommitArchive{
		SessionID:     sessionID,
		Segment:       seg,
		SnapshotSeq:   anchorSnapshot.GetSeq(),
		SnapshotBytes: snapBytes,
	}); err != nil {
		a.e.mu.Unlock()
		unlock()
		return err
	}
	a.e.applyCommitArchiveLocked(sessionID, seg, anchorSnapshot.GetSeq(), snapBytes)
	compact := a.e.prepareCompactLocked()
	a.e.mu.Unlock()
	unlock()
	compact.run()
	return nil
}

func (e *Engine) applyCommitArchiveLocked(sessionID string, seg storage.ArchiveSegment, snapSeq uint64, snapBytes []byte) {
	if old, ok := e.snapshots[sessionID]; !ok || old.seq <= snapSeq {
		e.snapshots[sessionID] = memSnapshotRow{seq: snapSeq, data: slices.Clone(snapBytes)}
	}
	now := seg.SealedAt.UTC()
	if now.IsZero() {
		now = e.now().UTC()
	}
	e.archives[sessionID] = append(e.archives[sessionID], seg)
	curObj, ok := e.archiveObjects[seg.BlobKey]
	if !ok {
		curObj = storage.ArchiveObject{BlobKey: seg.BlobKey, SessionID: sessionID, CreatedAt: now}
	}
	curObj.State = storage.ArchiveObjectActive
	curObj.ExpiresAt = now
	curObj.UpdatedAt = now
	e.archiveObjects[seg.BlobKey] = curObj

	// 裁剪 seg.ToSeq 之前的热事件，保留 seg.ToSeq 锚点及之后事件，并同步裁剪 txIDs。
	if s := e.logs[sessionID]; s != nil {
		keepFrom := seg.ToSeq - 1
		if keepFrom > s.baseSeq {
			delta := keepFrom - s.baseSeq
			if delta <= uint64(len(s.events)) {
				drop := int(delta) //nolint:gosec // bounded by len(s.events) above
				s.events = slices.Clone(s.events[drop:])
				if drop <= len(s.txIDs) {
					s.txIDs = slices.Clone(s.txIDs[drop:])
				} else {
					s.txIDs = make([]uint64, len(s.events))
				}
				s.baseSeq = keepFrom
			}
		}
	}
}

func (e *Engine) archiveSegmentReferencedLocked(sessionID, blobKey string) bool {
	for _, seg := range e.archives[sessionID] {
		if seg.BlobKey == blobKey {
			return true
		}
	}
	return false
}

func (a archiveStore) FenceSessionArchiveObjects(ctx context.Context, sessionID string, now time.Time) ([]storage.ArchiveObject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sessionID == "" {
		return nil, fmt.Errorf("%w: empty session_id", storage.ErrInvalid)
	}
	if now.IsZero() {
		now = a.e.now().UTC()
	} else {
		now = now.UTC()
	}
	_, unlock := a.e.lockSessionCtx(ctx, sessionID)
	a.e.mu.Lock()
	if err := a.e.persistLocked(walOpFenceArchive, walFenceArchive{SessionID: sessionID, Now: now}); err != nil {
		a.e.mu.Unlock()
		unlock()
		return nil, err
	}
	out := a.e.applyFenceArchiveLocked(sessionID, now)
	compact := a.e.prepareCompactLocked()
	a.e.mu.Unlock()
	unlock()
	compact.run()
	return out, nil
}

func (e *Engine) applyFenceArchiveLocked(sessionID string, now time.Time) []storage.ArchiveObject {
	var out []storage.ArchiveObject
	for key, obj := range e.archiveObjects {
		if obj.SessionID != sessionID {
			continue
		}
		if obj.State != storage.ArchiveObjectObsolete {
			if obj.State == storage.ArchiveObjectActive || obj.ExpiresAt.IsZero() {
				obj.ExpiresAt = now
			}
			obj.State = storage.ArchiveObjectObsolete
			obj.UpdatedAt = now
			e.archiveObjects[key] = obj
		}
		out = append(out, obj)
	}
	slices.SortFunc(out, func(x, y storage.ArchiveObject) int {
		return strings.Compare(x.BlobKey, y.BlobKey)
	})
	return out
}

func (a archiveStore) ReclaimableArchiveObjects(ctx context.Context, now time.Time, limit int) ([]storage.ArchiveObject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	}
	if now.IsZero() {
		now = a.e.now().UTC()
	} else {
		now = now.UTC()
	}
	a.e.mu.Lock()
	if err := a.e.persistLocked(walOpReclaimArchive, now); err != nil {
		a.e.mu.Unlock()
		return nil, err
	}
	out := a.e.applyReclaimArchiveLocked(now, limit)
	compact := a.e.prepareCompactLocked()
	a.e.mu.Unlock()
	compact.run()
	return out, nil
}

func (e *Engine) applyReclaimArchiveLocked(now time.Time, limit int) []storage.ArchiveObject {
	for key, obj := range e.archiveObjects {
		if obj.State != storage.ArchiveObjectStaging || obj.ExpiresAt.After(now) {
			continue
		}
		if e.archiveSegmentReferencedLocked(obj.SessionID, key) {
			obj.State = storage.ArchiveObjectActive
			obj.UpdatedAt = now
		} else {
			obj.State = storage.ArchiveObjectObsolete
			obj.UpdatedAt = now
		}
		e.archiveObjects[key] = obj
	}
	var out []storage.ArchiveObject
	for _, obj := range e.archiveObjects {
		if obj.State == storage.ArchiveObjectObsolete && !obj.ExpiresAt.After(now) {
			out = append(out, obj)
		}
	}
	slices.SortFunc(out, func(x, y storage.ArchiveObject) int {
		if c := x.ExpiresAt.Compare(y.ExpiresAt); c != 0 {
			return c
		}
		return cmp.Compare(x.BlobKey, y.BlobKey)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

func (a archiveStore) CompleteArchiveObjectDelete(ctx context.Context, blobKey string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if blobKey == "" {
		return nil
	}
	a.e.mu.Lock()
	obj, ok := a.e.archiveObjects[blobKey]
	if !ok || obj.State == storage.ArchiveObjectActive || a.e.archiveSegmentReferencedLocked(obj.SessionID, blobKey) {
		a.e.mu.Unlock()
		return nil
	}
	if err := a.e.persistLocked(walOpCompleteArchiveDel, blobKey); err != nil {
		a.e.mu.Unlock()
		return err
	}
	delete(a.e.archiveObjects, blobKey)
	compact := a.e.prepareCompactLocked()
	a.e.mu.Unlock()
	compact.run()
	return nil
}

func (a archiveStore) ArchiveObjectStats(ctx context.Context) (storage.ArchiveObjectStats, error) {
	if err := ctx.Err(); err != nil {
		return storage.ArchiveObjectStats{}, err
	}
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	var st storage.ArchiveObjectStats
	for _, obj := range a.e.archiveObjects {
		switch obj.State {
		case storage.ArchiveObjectStaging:
			st.Staging++
		case storage.ArchiveObjectActive:
			st.Active++
		case storage.ArchiveObjectObsolete:
			st.Obsolete++
		}
	}
	return st, nil
}

func (a archiveStore) DeleteSession(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, unlock := a.e.lockSessionCtx(ctx, sessionID)
	a.e.mu.Lock()
	if err := a.e.persistLocked(walOpDeleteArchive, sessionID); err != nil {
		a.e.mu.Unlock()
		unlock()
		return err
	}
	delete(a.e.archives, sessionID)
	compact := a.e.prepareCompactLocked()
	a.e.mu.Unlock()
	unlock()
	compact.run()
	return nil
}

func (a archiveStore) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	if segs := a.e.archives[sessionID]; len(segs) > 0 {
		return true, nil
	}
	for _, obj := range a.e.archiveObjects {
		if obj.SessionID == sessionID {
			return true, nil
		}
	}
	return false, nil
}
