package memlog

import (
	"context"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var _ storage.ArchiveStore = (*Log)(nil)

func (l *Log) GetManifest(ctx context.Context, sessionID string) (storage.ArchiveManifest, bool, error) {
	if err := ctx.Err(); err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	m, ok := l.archives[sessionID]
	return m, ok, nil
}

func (l *Log) CommitArchiveAndPrune(ctx context.Context, manifest storage.ArchiveManifest, sealedSnapshot *v1.SessionSnapshot) error {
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

	s := l.sessions[manifest.SessionID]
	if s == nil {
		return storage.ErrNotFound
	}
	head := s.baseSeq + uint64(len(s.events))
	if manifest.ArchivedThroughSeq > head || manifest.ArchivedThroughSeq <= s.baseSeq {
		return fmt.Errorf("%w: archive seq %d outside hot range (%d, %d]", storage.ErrConflict, manifest.ArchivedThroughSeq, s.baseSeq, head)
	}
	if prev, ok := l.archives[manifest.SessionID]; ok && prev.ArchivedThroughSeq >= manifest.ArchivedThroughSeq {
		return storage.ErrConflict
	}
	if l.snapshots != nil {
		if err := l.snapshots.Put(ctx, sealedSnapshot); err != nil {
			return err
		}
	}
	l.archives[manifest.SessionID] = manifest
	// 锚点保留裁剪：删除 seq < ArchivedThroughSeq 的热事件，仅保留 seq == ArchivedThroughSeq 单条锚点。
	anchorIdx := manifest.ArchivedThroughSeq - 1 - s.baseSeq
	if anchorIdx > 0 && anchorIdx < uint64(len(s.events)) {
		s.events = append([]*v1.Event(nil), s.events[anchorIdx:]...)
		s.baseSeq = manifest.ArchivedThroughSeq - 1
	}
	return nil
}

func (l *Log) DeleteSession(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.archives, sessionID)
	return nil
}

func (l *Log) HasSession(ctx context.Context, sessionID string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.archives[sessionID]
	return ok, nil
}
