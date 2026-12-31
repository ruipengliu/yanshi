package session

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const sealedArchiveSegmentVersion = 1

// 封存冷归档错误哨兵（Fail-Closed：摘要失配或冷段丢失绝不静默返回残缺历史）。
var (
	ErrArchiveCorrupt       = errors.New("session: sealed archive corrupt")
	ErrArchiveUnavailable   = errors.New("session: sealed archive unavailable")
	ErrArchiveNotConfigured = errors.New("session: cold archive not configured")
)

// ArchiveBlobKey 生成不含原始会话 ID 的安全对象键（零 PII），兼容 fsblob 与 s3blob。
func ArchiveBlobKey(sessionID string, throughSeq uint64) string {
	sum := sha256.Sum256([]byte(sessionID))
	return fmt.Sprintf("archives/%s/1-%d.yseg", hex.EncodeToString(sum[:16]), throughSeq)
}

// ArchiveSession 将 sessionID 的 [1..throughSeq] 事件、封存快照与副作用摘要打包写入对象存储，
// 回读校验 SHA-256 后再原子提交归档清单并裁剪热库前缀（保留 throughSeq 处单条锚点事件）。
func (s *Store) ArchiveSession(ctx context.Context, sessionID string, throughSeq uint64) (storage.ArchiveManifest, bool, error) {
	if s.Archives == nil || s.Blobs == nil {
		return storage.ArchiveManifest{}, false, ErrArchiveNotConfigured
	}
	if sessionID == "" || throughSeq == 0 {
		return storage.ArchiveManifest{}, false, fmt.Errorf("%w: invalid archive range", ErrInvalid)
	}
	if s.Deletions != nil {
		gone, err := lifecycle.Deleted(ctx, s.Deletions, sessionID)
		if err != nil {
			return storage.ArchiveManifest{}, false, err
		}
		if gone {
			return storage.ArchiveManifest{}, false, storage.ErrGone
		}
	}
	prev, hasPrev, err := s.Archives.GetManifest(ctx, sessionID)
	if err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	if hasPrev && prev.ArchivedThroughSeq >= throughSeq {
		return prev, false, nil
	}

	// 汇总 [1..throughSeq] 完整事件（如已有旧冷段则先校验回读再拼接热段）。
	allEvents, err := s.collectEventsThrough(ctx, sessionID, throughSeq, prev, hasPrev)
	if err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	if uint64(len(allEvents)) != throughSeq {
		return storage.ArchiveManifest{}, false, fmt.Errorf("%w: incomplete history (%d != %d)", ErrArchiveCorrupt, len(allEvents), throughSeq)
	}

	st := &State{SessionID: sessionID}
	if err := replay(st, allEvents); err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	snap := st.Snapshot()
	if snap == nil {
		// 存在未配对的 ScheduleFired 等不可快照边界时跳过本序号，不强行截断。
		return storage.ArchiveManifest{}, false, nil
	}

	now := time.Now().UTC()
	if s.Clock != nil {
		now = s.Clock.Now().UTC()
	}
	seg := &v1.SealedArchiveSegment{
		SegmentVersion:    sealedArchiveSegmentVersion,
		SessionId:         sessionID,
		FromSeq:           1,
		ToSeq:             throughSeq,
		SealedSnapshot:    snap,
		Events:            allEvents,
		EffectDisclosures: buildEffectDisclosures(st, allEvents),
		SealedAt:          timestamppb.New(now),
	}
	raw, err := proto.Marshal(seg)
	if err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	blobKey := ArchiveBlobKey(sessionID, throughSeq)

	if err := s.Blobs.Put(ctx, blobKey, bytes.NewReader(raw)); err != nil {
		return storage.ArchiveManifest{}, false, fmt.Errorf("%w: put blob: %w", ErrArchiveUnavailable, err)
	}
	// Fail-Closed：裁剪热事件之前必须回读对象存储并校验 SHA-256。
	if err := s.verifyArchiveBlob(ctx, blobKey, digest); err != nil {
		_ = s.Blobs.Delete(context.WithoutCancel(ctx), blobKey)
		return storage.ArchiveManifest{}, false, err
	}

	manifest := storage.ArchiveManifest{
		SessionID:          sessionID,
		ArchivedThroughSeq: throughSeq,
		BlobKey:            blobKey,
		SHA256:             digest,
		SizeBytes:          int64(len(raw)),
		SealedAt:           now,
	}
	if err := s.Archives.CommitArchiveAndPrune(ctx, manifest, snap); err != nil {
		_ = s.Blobs.Delete(context.WithoutCancel(ctx), blobKey)
		return storage.ArchiveManifest{}, false, err
	}
	if hasPrev && prev.BlobKey != "" && prev.BlobKey != blobKey {
		_ = s.Blobs.Delete(context.WithoutCancel(ctx), prev.BlobKey)
	}
	return manifest, true, nil
}

// ReadHistoryPage 读取会话事件页；当 after < archived_through_seq 时透明回源冷对象存储并严格校验 SHA-256。
func (s *Store) ReadHistoryPage(ctx context.Context, sessionID string, after uint64, limit int) ([]*v1.Event, error) {
	if s.Archives == nil {
		return eventlog.ReadPage(ctx, s.Log, sessionID, after, limit)
	}
	manifest, ok, err := s.Archives.GetManifest(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if !ok || after >= manifest.ArchivedThroughSeq {
		return eventlog.ReadPage(ctx, s.Log, sessionID, after, limit)
	}
	seg, err := s.loadArchiveSegment(ctx, manifest)
	if err != nil {
		return nil, err
	}
	var out []*v1.Event
	for _, ev := range seg.GetEvents() {
		if ev.GetSeq() <= after {
			continue
		}
		out = append(out, ev)
		if limit > 0 && len(out) >= limit {
			return out, nil
		}
	}
	remaining := 0
	if limit > 0 {
		remaining = limit - len(out)
		if remaining <= 0 {
			return out, nil
		}
	}
	hot, err := eventlog.ReadPage(ctx, s.Log, sessionID, manifest.ArchivedThroughSeq, remaining)
	if err != nil {
		return nil, err
	}
	return append(out, hot...), nil
}

// PurgeArchive 清除会话的冷归档对象与清单记录（供 Janitor 删除会话与防复活复查调用）。
func (s *Store) PurgeArchive(ctx context.Context, sessionID string) error {
	if s.Archives == nil {
		return nil
	}
	manifest, ok, err := s.Archives.GetManifest(ctx, sessionID)
	if err != nil {
		return err
	}
	if ok && manifest.BlobKey != "" && s.Blobs != nil {
		if err := s.Blobs.Delete(ctx, manifest.BlobKey); err != nil && !errors.Is(err, blob.ErrNotFound) {
			return err
		}
	}
	return s.Archives.DeleteSession(ctx, sessionID)
}

func (s *Store) collectEventsThrough(ctx context.Context, sessionID string, throughSeq uint64, prev storage.ArchiveManifest, hasPrev bool) ([]*v1.Event, error) {
	var all []*v1.Event
	hotAfter := uint64(0)
	if hasPrev && prev.ArchivedThroughSeq > 0 {
		seg, err := s.loadArchiveSegment(ctx, prev)
		if err != nil {
			return nil, err
		}
		all = append(all, seg.GetEvents()...)
		hotAfter = prev.ArchivedThroughSeq
	}
	for hotAfter < throughSeq {
		need := int(min(throughSeq-hotAfter, 512))
		page, err := eventlog.ReadPage(ctx, s.Log, sessionID, hotAfter, need)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			break
		}
		for _, ev := range page {
			if ev.GetSeq() > throughSeq {
				break
			}
			all = append(all, ev)
			hotAfter = ev.GetSeq()
		}
	}
	return all, nil
}

func (s *Store) verifyArchiveBlob(ctx context.Context, blobKey, wantSHA256 string) error {
	rc, err := s.Blobs.Get(ctx, blobKey)
	if err != nil {
		return fmt.Errorf("%w: verify read-back: %w", ErrArchiveUnavailable, err)
	}
	defer func() { _ = rc.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, rc); err != nil {
		return fmt.Errorf("%w: verify read-back: %w", ErrArchiveUnavailable, err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != wantSHA256 {
		return fmt.Errorf("%w: read-back digest mismatch", ErrArchiveCorrupt)
	}
	return nil
}

func (s *Store) loadArchiveSegment(ctx context.Context, manifest storage.ArchiveManifest) (*v1.SealedArchiveSegment, error) {
	if s.Blobs == nil {
		return nil, ErrArchiveUnavailable
	}
	rc, err := s.Blobs.Get(ctx, manifest.BlobKey)
	if err != nil {
		if errors.Is(err, blob.ErrNotFound) {
			return nil, fmt.Errorf("%w: archive blob missing", ErrArchiveCorrupt)
		}
		return nil, fmt.Errorf("%w: %w", ErrArchiveUnavailable, err)
	}
	defer func() { _ = rc.Close() }()
	raw, err := io.ReadAll(rc)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrArchiveUnavailable, err)
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != manifest.SHA256 {
		return nil, fmt.Errorf("%w: sha256 mismatch", ErrArchiveCorrupt)
	}
	seg := &v1.SealedArchiveSegment{}
	if err := proto.Unmarshal(raw, seg); err != nil {
		return nil, fmt.Errorf("%w: invalid segment protobuf: %w", ErrArchiveCorrupt, err)
	}
	if seg.GetSegmentVersion() != sealedArchiveSegmentVersion ||
		seg.GetSessionId() != manifest.SessionID ||
		seg.GetFromSeq() != 1 ||
		seg.GetToSeq() != manifest.ArchivedThroughSeq ||
		uint64(len(seg.GetEvents())) != manifest.ArchivedThroughSeq {
		return nil, fmt.Errorf("%w: archive segment metadata mismatch", ErrArchiveCorrupt)
	}
	return seg, nil
}

func buildEffectDisclosures(st *State, events []*v1.Event) []*v1.EffectDisclosureDigest {
	byID := map[string]*v1.EffectDisclosureDigest{}
	for _, ev := range events {
		if disp := ev.GetEffectDispatched(); disp != nil {
			id := disp.GetEffectId()
			if id == "" {
				continue
			}
			d := byID[id]
			if d == nil {
				d = &v1.EffectDisclosureDigest{EffectId: id}
				byID[id] = d
			}
			d.CapabilityId = disp.GetAdapterId()
			d.ParamsSha256 = disp.GetParamsSha256()
			d.ApprovalProofId = disp.GetApprovalProofId()
		}
	}
	for id, tr := range st.EffectStates.All {
		d := byID[id]
		if d == nil {
			d = &v1.EffectDisclosureDigest{EffectId: id}
			byID[id] = d
		}
		d.OutcomeKnowledge = tr.OutcomeKnowledge
	}
	if len(byID) == 0 {
		return nil
	}
	out := make([]*v1.EffectDisclosureDigest, 0, len(byID))
	for _, d := range byID {
		out = append(out, d)
	}
	slices.SortFunc(out, func(a, b *v1.EffectDisclosureDigest) int {
		return strings.Compare(a.GetEffectId(), b.GetEffectId())
	})
	return out
}
