package memlog

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	_ storage.ArchiveStore        = (*Log)(nil)
	_ storage.ArchiveObjectLedger = (*Log)(nil)
)

func (l *Log) ensureArchiveObjectsLocked() {
	if l.archiveObjects == nil {
		l.archiveObjects = map[string]storage.ArchiveObject{}
	}
}

func (l *Log) GetManifest(ctx context.Context, sessionID string) (storage.ArchiveManifest, bool, error) {
	if err := ctx.Err(); err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	m, ok := l.archives[sessionID]
	return m, ok, nil
}

func (l *Log) StageArchiveObject(ctx context.Context, sessionID, blobKey string, now, expiresAt time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sessionID == "" || blobKey == "" || now.IsZero() || expiresAt.IsZero() || expiresAt.Before(now) {
		return fmt.Errorf("%w: invalid archive object stage arguments", storage.ErrInvalid)
	}
	if l.deletions != nil {
		gone, err := lifecycle.Deleted(ctx, l.deletions, sessionID)
		if err != nil {
			return err
		}
		if gone {
			return storage.ErrGone
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ensureArchiveObjectsLocked()
	if _, exists := l.archiveObjects[blobKey]; exists {
		return storage.ErrConflict
	}
	l.archiveObjects[blobKey] = storage.ArchiveObject{
		BlobKey:   blobKey,
		SessionID: sessionID,
		State:     storage.ArchiveObjectStaging,
		ExpiresAt: expiresAt.UTC(),
		CreatedAt: now.UTC(),
		UpdatedAt: now.UTC(),
	}
	return nil
}

func (l *Log) CommitArchiveAndPrune(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error {
	return l.commitArchiveAndPrune(ctx, manifest, sealedSnapshot, false)
}

func (l *Log) CommitStagedArchiveAndPrune(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error {
	return l.commitArchiveAndPrune(ctx, manifest, sealedSnapshot, true)
}

func (l *Log) commitArchiveAndPrune(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot, requireStaged bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if manifest.SessionID == "" || manifest.ArchivedThroughSeq == 0 || manifest.BlobKey == "" || manifest.SHA256 == "" || manifest.SizeBytes <= 0 {
		return fmt.Errorf("%w: invalid archive manifest", storage.ErrInvalid)
	}
	if sealedSnapshot.GetSessionId() != manifest.SessionID || sealedSnapshot.GetSeq() != manifest.ArchivedThroughSeq {
		return fmt.Errorf("%w: sealed snapshot does not match manifest", storage.ErrInvalid)
	}
	// 先校验墓碑（Fail-Closed）：已标记删除的会话不得写入归档清单。
	if l.deletions != nil {
		gone, err := lifecycle.Deleted(ctx, l.deletions, manifest.SessionID)
		if err != nil {
			return err
		}
		if gone {
			return storage.ErrGone
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	l.ensureArchiveObjectsLocked()

	if existing, ok := l.archiveObjects[manifest.BlobKey]; ok {
		if existing.SessionID != manifest.SessionID || existing.State == storage.ArchiveObjectObsolete || (requireStaged && existing.State != storage.ArchiveObjectStaging) {
			return fmt.Errorf("%w: archive object fenced or mismatched", storage.ErrConflict)
		}
	} else if requireStaged {
		return fmt.Errorf("%w: staged archive object missing or already reclaimed", storage.ErrConflict)
	}

	s := l.sessions[manifest.SessionID]
	if s == nil {
		return storage.ErrNotFound
	}
	head := s.baseSeq + uint64(len(s.events))
	if manifest.ArchivedThroughSeq > head || manifest.ArchivedThroughSeq <= s.baseSeq {
		return fmt.Errorf("%w: archive seq %d outside hot range (%d, %d]", storage.ErrConflict, manifest.ArchivedThroughSeq, s.baseSeq, head)
	}
	prev, hasPrev := l.archives[manifest.SessionID]
	if hasPrev && prev.ArchivedThroughSeq >= manifest.ArchivedThroughSeq {
		return storage.ErrConflict
	}
	if l.snapshots != nil {
		if err := l.snapshots.Put(ctx, sealedSnapshot); err != nil {
			return err
		}
	}
	now := manifest.SealedAt.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	l.archives[manifest.SessionID] = manifest
	if hasPrev && prev.BlobKey != "" && prev.BlobKey != manifest.BlobKey {
		prevObj, ok := l.archiveObjects[prev.BlobKey]
		if !ok {
			prevCreated := prev.SealedAt.UTC()
			if prevCreated.IsZero() {
				prevCreated = now
			}
			prevObj = storage.ArchiveObject{
				BlobKey:   prev.BlobKey,
				SessionID: manifest.SessionID,
				CreatedAt: prevCreated,
			}
		}
		prevObj.State = storage.ArchiveObjectObsolete
		prevObj.ExpiresAt = now
		prevObj.UpdatedAt = now
		l.archiveObjects[prev.BlobKey] = prevObj
	}
	curObj, ok := l.archiveObjects[manifest.BlobKey]
	if !ok {
		curObj = storage.ArchiveObject{
			BlobKey:   manifest.BlobKey,
			SessionID: manifest.SessionID,
			CreatedAt: now,
		}
	}
	curObj.State = storage.ArchiveObjectActive
	curObj.ExpiresAt = now
	curObj.UpdatedAt = now
	l.archiveObjects[manifest.BlobKey] = curObj

	// 锚点保留裁剪：删除 seq < ArchivedThroughSeq 的热事件，仅保留 seq == ArchivedThroughSeq 单条锚点。
	anchorIdx := manifest.ArchivedThroughSeq - 1 - s.baseSeq
	if anchorIdx > 0 && anchorIdx < uint64(len(s.events)) {
		s.events = append([]*v1.Event(nil), s.events[anchorIdx:]...)
		s.baseSeq = manifest.ArchivedThroughSeq - 1
	}
	return nil
}

func (l *Log) FenceSessionArchiveObjects(ctx context.Context, sessionID string, now time.Time) ([]storage.ArchiveObject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sessionID == "" {
		return nil, fmt.Errorf("%w: empty session id", storage.ErrInvalid)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ensureArchiveObjectsLocked()

	if manifest, ok := l.archives[sessionID]; ok && manifest.BlobKey != "" {
		if _, tracked := l.archiveObjects[manifest.BlobKey]; !tracked {
			created := manifest.SealedAt.UTC()
			if created.IsZero() {
				created = now
			}
			l.archiveObjects[manifest.BlobKey] = storage.ArchiveObject{
				BlobKey:   manifest.BlobKey,
				SessionID: sessionID,
				State:     storage.ArchiveObjectActive,
				ExpiresAt: now,
				CreatedAt: created,
				UpdatedAt: now,
			}
		}
	}
	var out []storage.ArchiveObject
	for key, obj := range l.archiveObjects {
		if obj.SessionID != sessionID {
			continue
		}
		if obj.State == storage.ArchiveObjectActive {
			obj.ExpiresAt = now
		}
		obj.State = storage.ArchiveObjectObsolete
		obj.UpdatedAt = now
		l.archiveObjects[key] = obj
		out = append(out, obj)
	}
	slices.SortFunc(out, func(a, b storage.ArchiveObject) int {
		return strings.Compare(a.BlobKey, b.BlobKey)
	})
	return out, nil
}

func (l *Log) ReclaimableArchiveObjects(ctx context.Context, now time.Time, limit int) ([]storage.ArchiveObject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ensureArchiveObjectsLocked()

	// 先在持锁下将已过期的 staging 对象围栏转为 obsolete（若发现已被提交为活跃清单则自愈为 active）。
	for key, obj := range l.archiveObjects {
		if obj.State != storage.ArchiveObjectStaging || obj.ExpiresAt.After(now) {
			continue
		}
		if m, ok := l.archives[obj.SessionID]; ok && m.BlobKey == obj.BlobKey {
			obj.State = storage.ArchiveObjectActive
			obj.UpdatedAt = now
			l.archiveObjects[key] = obj
			continue
		}
		obj.State = storage.ArchiveObjectObsolete
		obj.UpdatedAt = now
		l.archiveObjects[key] = obj
	}

	var out []storage.ArchiveObject
	for _, obj := range l.archiveObjects {
		if obj.State == storage.ArchiveObjectObsolete && !obj.ExpiresAt.After(now) {
			out = append(out, obj)
		}
	}
	slices.SortFunc(out, func(a, b storage.ArchiveObject) int {
		if c := cmp.Compare(a.ExpiresAt.UnixNano(), b.ExpiresAt.UnixNano()); c != 0 {
			return c
		}
		return strings.Compare(a.BlobKey, b.BlobKey)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (l *Log) CompleteArchiveObjectDelete(ctx context.Context, blobKey string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if blobKey == "" {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	obj, ok := l.archiveObjects[blobKey]
	if !ok || obj.State == storage.ArchiveObjectActive {
		return nil
	}
	if m, hasManifest := l.archives[obj.SessionID]; hasManifest && m.BlobKey == blobKey {
		return nil
	}
	delete(l.archiveObjects, blobKey)
	return nil
}

func (l *Log) ArchiveObjectStats(ctx context.Context) (storage.ArchiveObjectStats, error) {
	if err := ctx.Err(); err != nil {
		return storage.ArchiveObjectStats{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	var st storage.ArchiveObjectStats
	for _, obj := range l.archiveObjects {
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

func (l *Log) DeleteSession(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.archives, sessionID)
	for key, obj := range l.archiveObjects {
		if obj.SessionID == sessionID && obj.State != storage.ArchiveObjectObsolete {
			delete(l.archiveObjects, key)
		}
	}
	return nil
}

func (l *Log) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.archives[sessionID]; ok {
		return true, nil
	}
	for _, obj := range l.archiveObjects {
		if obj.SessionID == sessionID {
			return true, nil
		}
	}
	return false, nil
}
