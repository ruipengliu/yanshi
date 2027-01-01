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
	defer unlock()

	e.mu.Lock()
	if err := errIfClosed(e.closed); err != nil {
		e.mu.Unlock()
		return 0, err
	}
	head, lines, err := e.appendLocked(scope, expectedSeq, wake, envelopes, clones)
	e.mu.Unlock()
	if err != nil {
		return 0, err
	}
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

func (e *Engine) appendLocked(scope storage.Scope, expectedSeq uint64, wake *storage.Wake, envelopes []storage.OutboxEnvelope, clones []*v1.Event) (uint64, map[string]bool, error) {
	if e.blockedLocked(scope) {
		return 0, nil, storage.ErrGone
	}
	if err := e.validateEnvelopesLocked(scope, expectedSeq, len(clones), envelopes); err != nil {
		return 0, nil, err
	}
	var head uint64
	if s := e.logs[scope.SessionID]; s != nil {
		head = s.baseSeq + uint64(len(s.events))
	}
	if head != expectedSeq {
		return 0, nil, storage.ErrConflict
	}
	if expectedSeq > 0 && storage.InteractionRequiresWatermark(clones) && e.interWatermark[scope.SessionID] != expectedSeq {
		return 0, nil, storage.ErrNotReady
	}
	if wake != nil {
		if err := e.checkAdmissionLocked(e.queue, scope.SessionID, *wake); err != nil {
			return 0, nil, err
		}
	}
	if err := e.persistAppendLocked(scope, expectedSeq, wake, envelopes, clones); err != nil {
		return 0, nil, err
	}
	newHead := e.applyAppendLocked(scope, expectedSeq, wake, envelopes, clones)
	e.maybeCompactLocked()
	return newHead, e.lastOutboxLines(envelopes), nil
}

func (e *Engine) applyAppendLocked(scope storage.Scope, expectedSeq uint64, wake *storage.Wake, envelopes []storage.OutboxEnvelope, clones []*v1.Event) uint64 {
	s := e.streamLocked(scope.SessionID)
	s.events = append(s.events, clones...)
	newHead := s.baseSeq + uint64(len(s.events))
	if newHead > 1 {
		e.confirmedCreations[scope.SessionID] = true
	}
	close(s.changed)
	s.changed = make(chan struct{})
	e.indexAppendLocked(scope.SessionID, expectedSeq, clones)
	lines := e.appendOutboxLocked(envelopes)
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
	defer unlock()
	l.e.mu.Lock()
	defer l.e.mu.Unlock()
	if err := l.e.persistLocked(walOpDeleteLog, sessionID); err != nil {
		return err
	}
	delete(l.e.logs, sessionID)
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

// --- ArchiveStore (including crash-safe ArchiveObject lifecycle ledger) ---

func (a archiveStore) GetManifest(ctx context.Context, sessionID string) (storage.ArchiveManifest, bool, error) {
	if err := ctx.Err(); err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	m, ok := a.e.archives[sessionID]
	return m, ok, nil
}

func (a archiveStore) StageArchiveObject(ctx context.Context, sessionID, blobKey string, now, expiresAt time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sessionID == "" || blobKey == "" || now.IsZero() || expiresAt.IsZero() || expiresAt.Before(now) {
		return fmt.Errorf("%w: invalid archive object stage arguments", storage.ErrInvalid)
	}
	_, unlock := a.e.lockSessionCtx(ctx, sessionID)
	defer unlock()
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	if a.e.blockedLocked(storage.Scope{SessionID: sessionID}) {
		return storage.ErrGone
	}
	if _, exists := a.e.archiveObjects[blobKey]; exists {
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
		return err
	}
	a.e.archiveObjects[blobKey] = obj
	return nil
}

func (a archiveStore) CommitArchiveAndPrune(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error {
	return a.commit(ctx, manifest, sealedSnapshot, false)
}

func (a archiveStore) CommitStagedArchiveAndPrune(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error {
	return a.commit(ctx, manifest, sealedSnapshot, true)
}

func (a archiveStore) commit(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot, requireStaged bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if manifest.SessionID == "" || manifest.ArchivedThroughSeq == 0 || manifest.BlobKey == "" || manifest.SHA256 == "" || manifest.SizeBytes <= 0 {
		return fmt.Errorf("%w: invalid archive manifest", storage.ErrInvalid)
	}
	if sealedSnapshot.GetSessionId() != manifest.SessionID || sealedSnapshot.GetSeq() != manifest.ArchivedThroughSeq {
		return fmt.Errorf("%w: sealed snapshot does not match manifest", storage.ErrInvalid)
	}
	snapBytes, err := v1.MarshalSnapshot(sealedSnapshot)
	if err != nil {
		return err
	}
	_, unlock := a.e.lockSessionCtx(ctx, manifest.SessionID)
	defer unlock()
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	if a.e.blockedLocked(storage.Scope{SessionID: manifest.SessionID}) {
		return storage.ErrGone
	}
	if existing, ok := a.e.archiveObjects[manifest.BlobKey]; ok {
		if existing.SessionID != manifest.SessionID || existing.State == storage.ArchiveObjectObsolete || (requireStaged && existing.State != storage.ArchiveObjectStaging) {
			return fmt.Errorf("%w: archive object fenced or mismatched", storage.ErrConflict)
		}
	} else if requireStaged {
		return fmt.Errorf("%w: staged archive object missing or already reclaimed", storage.ErrConflict)
	}
	s := a.e.logs[manifest.SessionID]
	if s == nil {
		return storage.ErrNotFound
	}
	head := s.baseSeq + uint64(len(s.events))
	if manifest.ArchivedThroughSeq > head || manifest.ArchivedThroughSeq <= s.baseSeq {
		return fmt.Errorf("%w: archive seq %d outside hot range (%d, %d]", storage.ErrConflict, manifest.ArchivedThroughSeq, s.baseSeq, head)
	}
	prev, hasPrev := a.e.archives[manifest.SessionID]
	if hasPrev && prev.ArchivedThroughSeq >= manifest.ArchivedThroughSeq {
		return storage.ErrConflict
	}
	if err := a.e.persistLocked(walOpCommitArchive, walCommitArchive{
		Manifest:      manifest,
		SnapshotBytes: snapBytes,
		RequireStaged: requireStaged,
	}); err != nil {
		return err
	}
	a.e.applyCommitArchiveLocked(manifest, snapBytes)
	return nil
}

func (e *Engine) applyCommitArchiveLocked(manifest storage.ArchiveManifest, snapBytes []byte) {
	if old, ok := e.snapshots[manifest.SessionID]; !ok || old.seq <= manifest.ArchivedThroughSeq {
		e.snapshots[manifest.SessionID] = memSnapshotRow{seq: manifest.ArchivedThroughSeq, data: slices.Clone(snapBytes)}
	}
	now := manifest.SealedAt.UTC()
	if now.IsZero() {
		now = e.now().UTC()
	}
	prev, hasPrev := e.archives[manifest.SessionID]
	e.archives[manifest.SessionID] = manifest
	if hasPrev && prev.BlobKey != "" && prev.BlobKey != manifest.BlobKey {
		prevObj, ok := e.archiveObjects[prev.BlobKey]
		if !ok {
			prevCreated := prev.SealedAt.UTC()
			if prevCreated.IsZero() {
				prevCreated = now
			}
			prevObj = storage.ArchiveObject{BlobKey: prev.BlobKey, SessionID: manifest.SessionID, CreatedAt: prevCreated}
		}
		prevObj.State = storage.ArchiveObjectObsolete
		prevObj.ExpiresAt = now
		prevObj.UpdatedAt = now
		e.archiveObjects[prev.BlobKey] = prevObj
	}
	curObj, ok := e.archiveObjects[manifest.BlobKey]
	if !ok {
		curObj = storage.ArchiveObject{BlobKey: manifest.BlobKey, SessionID: manifest.SessionID, CreatedAt: now}
	}
	curObj.State = storage.ArchiveObjectActive
	curObj.ExpiresAt = now
	curObj.UpdatedAt = now
	e.archiveObjects[manifest.BlobKey] = curObj

	// Prune events strictly before ArchivedThroughSeq, keeping the single anchor event.
	if s := e.logs[manifest.SessionID]; s != nil {
		keepFrom := manifest.ArchivedThroughSeq - 1
		if keepFrom > s.baseSeq {
			delta := keepFrom - s.baseSeq
			if delta <= uint64(len(s.events)) {
				drop := int(delta) //nolint:gosec // bounded by len(s.events) above
				s.events = slices.Clone(s.events[drop:])
				s.baseSeq = keepFrom
			}
		}
	}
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
	defer unlock()
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	if err := a.e.persistLocked(walOpFenceArchive, walFenceArchive{SessionID: sessionID, Now: now}); err != nil {
		return nil, err
	}
	return a.e.applyFenceArchiveLocked(sessionID, now), nil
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
	defer a.e.mu.Unlock()
	if err := a.e.persistLocked(walOpReclaimArchive, now); err != nil {
		return nil, err
	}
	return a.e.applyReclaimArchiveLocked(now, limit), nil
}

func (e *Engine) applyReclaimArchiveLocked(now time.Time, limit int) []storage.ArchiveObject {
	for key, obj := range e.archiveObjects {
		if obj.State != storage.ArchiveObjectStaging || obj.ExpiresAt.After(now) {
			continue
		}
		if m, ok := e.archives[obj.SessionID]; ok && m.BlobKey == key {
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
	defer a.e.mu.Unlock()
	obj, ok := a.e.archiveObjects[blobKey]
	if !ok || obj.State == storage.ArchiveObjectActive {
		return nil
	}
	if m, has := a.e.archives[obj.SessionID]; has && m.BlobKey == blobKey {
		return nil
	}
	if err := a.e.persistLocked(walOpCompleteArchiveDel, blobKey); err != nil {
		return err
	}
	delete(a.e.archiveObjects, blobKey)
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
	defer unlock()
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	if err := a.e.persistLocked(walOpDeleteArchive, sessionID); err != nil {
		return err
	}
	delete(a.e.archives, sessionID)
	return nil
}

func (a archiveStore) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	a.e.mu.Lock()
	defer a.e.mu.Unlock()
	if _, ok := a.e.archives[sessionID]; ok {
		return true, nil
	}
	for _, obj := range a.e.archiveObjects {
		if obj.SessionID == sessionID {
			return true, nil
		}
	}
	return false, nil
}
