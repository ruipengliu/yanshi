package session

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const (
	sealedArchiveSegmentVersion = 1
	// DefaultMaxArchiveSegmentBytes 是单个冷归档段的默认读写硬上限（64 MiB），防止恶意或异常大段引发 OOM。
	DefaultMaxArchiveSegmentBytes int64 = 64 << 20
	// DefaultArchiveStageTTL 是冷段上传前的默认 staging 租约时长；超期且未提交的对象可被后台对账围栏并物理删除。
	DefaultArchiveStageTTL = 15 * time.Minute
)

type archiveTooLargeError struct{}

func (archiveTooLargeError) Error() string         { return "session: sealed archive exceeds size limit" }
func (archiveTooLargeError) Unwrap() error         { return ErrArchiveUnavailable }
func (archiveTooLargeError) SafeErrorCode() string { return "archive_too_large" }

// 封存冷归档错误哨兵（Fail-Closed：摘要失配或冷段丢失绝不静默返回残缺历史）。
var (
	ErrArchiveCorrupt       = tracing.NewError("archive_corrupt", "session: sealed archive corrupt")
	ErrArchiveUnavailable   = tracing.NewError("archive_unavailable", "session: sealed archive unavailable")
	ErrArchiveTooLarge      = error(archiveTooLargeError{})
	ErrArchiveNotConfigured = tracing.NewError("archive_not_configured", "session: cold archive not configured")
)

func (s *Store) maxArchiveSegmentBytes() int64 {
	if s != nil && s.MaxArchiveSegmentBytes > 0 {
		return s.MaxArchiveSegmentBytes
	}
	return DefaultMaxArchiveSegmentBytes
}

func (s *Store) archiveStageTTL() time.Duration {
	if s != nil && s.ArchiveStageTTL > 0 {
		return s.ArchiveStageTTL
	}
	return DefaultArchiveStageTTL
}

func (s *Store) nowUTC() time.Time {
	if s != nil && s.Clock != nil {
		return s.Clock.Now().UTC()
	}
	return time.Now().UTC()
}

func (s *Store) archiveLedger() (storage.ArchiveStore, bool) {
	if s == nil || s.Archives == nil {
		return nil, false
	}
	return s.Archives, true
}

func isBlobNotFound(err error) bool {
	return errors.Is(err, blob.ErrNotFound) || errors.Is(err, storage.ErrNotFound)
}

// ArchiveBlobKey 生成不含原始会话 ID 的安全对象键（零 PII），兼容 fsblob 与 s3blob。
func ArchiveBlobKey(sessionID string, throughSeq uint64) string {
	sum := sha256.Sum256([]byte(sessionID))
	return fmt.Sprintf("archives/%s/1-%d-%s.yseg", hex.EncodeToString(sum[:16]), throughSeq, rand.Text())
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
	if hasPrev && (prev.SessionID != sessionID || prev.ArchivedThroughSeq == 0) {
		return storage.ArchiveManifest{}, false, ErrArchiveCorrupt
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

	now := s.nowUTC()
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
	if int64(len(raw)) > s.maxArchiveSegmentBytes() {
		return storage.ArchiveManifest{}, false, fmt.Errorf("%w: segment size %d exceeds limit %d", ErrArchiveTooLarge, len(raw), s.maxArchiveSegmentBytes())
	}
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	blobKey := ArchiveBlobKey(sessionID, throughSeq)

	ledger, hasLedger := s.archiveLedger()
	if hasLedger {
		if err := ledger.StageArchiveObject(ctx, sessionID, blobKey, now, now.Add(s.archiveStageTTL())); err != nil {
			return storage.ArchiveManifest{}, false, err
		}
	}

	cleanupUncommitted := func(key string) {
		post := context.WithoutCancel(ctx)
		if delErr := s.Blobs.Delete(post, key); delErr == nil || isBlobNotFound(delErr) {
			if hasLedger {
				_ = ledger.CompleteArchiveObjectDelete(post, key)
			}
		}
	}

	if err := s.Blobs.Put(ctx, blobKey, bytes.NewReader(raw)); err != nil {
		cleanupUncommitted(blobKey)
		return storage.ArchiveManifest{}, false, fmt.Errorf("%w: put blob: %w", ErrArchiveUnavailable, err)
	}
	// Fail-Closed：裁剪热事件之前必须回读对象存储并校验大小与 SHA-256。
	if err := s.verifyArchiveBlob(ctx, blobKey, digest, int64(len(raw))); err != nil {
		cleanupUncommitted(blobKey)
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
	var commitErr error
	if hasLedger {
		commitErr = ledger.CommitStagedArchiveAndPrune(ctx, manifest, snap)
	} else {
		commitErr = s.Archives.CommitArchiveAndPrune(ctx, manifest, snap)
	}
	if commitErr != nil {
		// 连接中断时提交可能还在进行。仅清理存储已明确拒绝的独占对象；未知提交保留给后台账本对账。
		if errors.Is(commitErr, storage.ErrConflict) || errors.Is(commitErr, storage.ErrGone) || errors.Is(commitErr, storage.ErrInvalid) || errors.Is(commitErr, storage.ErrNotFound) {
			post := context.WithoutCancel(ctx)
			if current, found, checkErr := s.Archives.GetManifest(post, sessionID); checkErr == nil && (!found || current.BlobKey != blobKey) {
				cleanupUncommitted(blobKey)
			}
		}
		return storage.ArchiveManifest{}, false, commitErr
	}
	if hasPrev && prev.BlobKey != "" && prev.BlobKey != blobKey {
		cleanupUncommitted(prev.BlobKey)
	}
	return manifest, true, nil
}

// History 为仍需 Wait 等日志能力的读者保留原日志，只替换历史读取。
func (s *Store) History() eventlog.Log {
	if s.Archives == nil {
		return s.Log
	}
	return historyLog{Log: s.Log, store: s}
}

type historyLog struct {
	eventlog.Log
	store *Store
}

func (h historyLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	return h.store.ReadHistoryPage(ctx, sid, after, limit)
}

// ReadCreations 优先复用热库批量查询，裁剪导致序号缺口时才逐会话回源。
func (h historyLog) ReadCreations(ctx context.Context, ids []string) ([]*v1.Event, error) {
	if _, ok := h.Log.(eventlog.CreationReader); ok {
		rows, err := eventlog.Creations(ctx, h.Log, ids)
		if !errors.Is(err, eventlog.ErrPruned) {
			return rows, err
		}
	}
	return eventlog.Creations(ctx, struct{ eventlog.Log }{h}, ids)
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
	if ok && (manifest.SessionID != sessionID || manifest.ArchivedThroughSeq == 0) {
		return nil, ErrArchiveCorrupt
	}
	if !ok || after >= manifest.ArchivedThroughSeq {
		return eventlog.ReadPage(ctx, s.Log, sessionID, after, limit)
	}
	return s.readArchivedPage(ctx, manifest, after, limit)
}

func (s *Store) readArchivedPage(ctx context.Context, manifest storage.ArchiveManifest, after uint64, limit int) ([]*v1.Event, error) {
	sessionID := manifest.SessionID
	seg, err := s.loadArchiveSegment(ctx, manifest)
	if err != nil {
		return nil, err
	}
	// 日志已清理时，不能凭尚未清理的清单恢复会话。
	anchor := manifest.ArchivedThroughSeq
	n := anchor - after
	if limit > 0 {
		n = min(n, uint64(limit))
	}
	cold := seg.GetEvents()[after : after+n : after+n]
	hotLimit := 0
	if limit > 0 {
		hotLimit = limit - len(cold) + 1
	}
	hot, err := eventlog.ReadPage(ctx, s.Log, sessionID, anchor-1, hotLimit)
	if err != nil {
		return nil, err
	}
	if len(hot) == 0 {
		return nil, ErrGone
	}
	if !proto.Equal(hot[0], seg.GetEvents()[anchor-1]) {
		return nil, ErrArchiveCorrupt
	}
	return append(cold, hot[1:]...), nil
}

// PurgeArchive 清除会话的全部冷归档对象与清单记录（供 Janitor 删除会话与防复活复查调用）。
// 当后端实现 ArchiveObjectLedger 时，会先对会话全部已追踪对象（active/staging/obsolete）执行原子围栏并逐一物理删除；
// 仍在租约内的并发 staging 对象会在即时尝试删除后保留围栏行，待租约到期后由后台对账再补扫一次以防延迟写入残留。
func (s *Store) PurgeArchive(ctx context.Context, sessionID string) error {
	if s.Archives == nil {
		return nil
	}
	if ledger, ok := s.archiveLedger(); ok {
		now := s.nowUTC()
		objs, err := ledger.FenceSessionArchiveObjects(ctx, sessionID, now)
		if err != nil {
			return err
		}
		manifest, hasManifest, err := s.Archives.GetManifest(ctx, sessionID)
		if err != nil {
			return err
		}
		if (len(objs) > 0 || (hasManifest && manifest.BlobKey != "")) && s.Blobs == nil {
			return ErrArchiveNotConfigured
		}
		deleted := make(map[string]bool, len(objs))
		var completable []string
		for _, obj := range objs {
			if obj.BlobKey == "" {
				continue
			}
			if err := s.Blobs.Delete(ctx, obj.BlobKey); err != nil && !isBlobNotFound(err) {
				return err
			}
			deleted[obj.BlobKey] = true
			if obj.ExpiresAt.IsZero() || !obj.ExpiresAt.After(now) {
				completable = append(completable, obj.BlobKey)
			}
		}
		if hasManifest && manifest.BlobKey != "" && !deleted[manifest.BlobKey] {
			if err := s.Blobs.Delete(ctx, manifest.BlobKey); err != nil && !isBlobNotFound(err) {
				return err
			}
		}
		if err := s.Archives.DeleteSession(ctx, sessionID); err != nil {
			return err
		}
		for _, key := range completable {
			if err := ledger.CompleteArchiveObjectDelete(ctx, key); err != nil {
				return err
			}
		}
		return nil
	}
	manifest, ok, err := s.Archives.GetManifest(ctx, sessionID)
	if err != nil {
		return err
	}
	if ok && manifest.BlobKey != "" {
		if s.Blobs == nil {
			return ErrArchiveNotConfigured
		}
		if err := s.Blobs.Delete(ctx, manifest.BlobKey); err != nil && !isBlobNotFound(err) {
			return err
		}
	}
	return s.Archives.DeleteSession(ctx, sessionID)
}

// ReconcileArchiveObjects 回收已过期 staging 与待删除 obsolete 冷归档对象，实现崩溃孤儿、提交回包丢失与旧段删除失败的自动收敛。
func (s *Store) ReconcileArchiveObjects(ctx context.Context, limit int) (int, error) {
	if s == nil || s.Archives == nil || s.Blobs == nil {
		return 0, nil
	}
	ledger, ok := s.archiveLedger()
	if !ok {
		return 0, nil
	}
	objs, err := ledger.ReclaimableArchiveObjects(ctx, s.nowUTC(), limit)
	if err != nil {
		return 0, err
	}
	var reclaimed int
	var firstErr error
	for _, obj := range objs {
		if err := ctx.Err(); err != nil {
			return reclaimed, err
		}
		if err := s.Blobs.Delete(ctx, obj.BlobKey); err != nil && !isBlobNotFound(err) {
			metrics.ArchiveReconcileErrors.WithLabelValues().Inc()
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if err := ledger.CompleteArchiveObjectDelete(ctx, obj.BlobKey); err != nil {
			metrics.ArchiveReconcileErrors.WithLabelValues().Inc()
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		reclaimed++
		metrics.ArchiveObjectsReclaimed.WithLabelValues().Inc()
	}
	return reclaimed, firstErr
}

// ArchiveObjectStats 返回冷归档对象账本的各状态计数；后端未实现 ArchiveObjectLedger 时返回 ok=false。
func (s *Store) ArchiveObjectStats(ctx context.Context) (storage.ArchiveObjectStats, bool, error) {
	ledger, ok := s.archiveLedger()
	if !ok {
		return storage.ArchiveObjectStats{}, false, nil
	}
	st, err := ledger.ArchiveObjectStats(ctx)
	return st, true, err
}

func (s *Store) collectEventsThrough(ctx context.Context, sessionID string, throughSeq uint64, prev storage.ArchiveManifest, hasPrev bool) ([]*v1.Event, error) {
	var all []*v1.Event
	hotAfter := uint64(0)
	if hasPrev && prev.ArchivedThroughSeq > 0 {
		events, err := s.readArchivedPage(ctx, prev, 0, int(min(prev.ArchivedThroughSeq, math.MaxInt)))
		if err != nil {
			return nil, err
		}
		all = events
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

func (s *Store) verifyArchiveBlob(ctx context.Context, blobKey, wantSHA256 string, wantSize int64) error {
	rc, err := s.Blobs.Get(ctx, blobKey)
	if err != nil {
		if isBlobNotFound(err) {
			return fmt.Errorf("%w: verify read-back missing", ErrArchiveCorrupt)
		}
		return fmt.Errorf("%w: verify read-back: %w", ErrArchiveUnavailable, err)
	}
	defer func() { _ = rc.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(rc, wantSize+1))
	if err != nil {
		return fmt.Errorf("%w: verify read-back: %w", ErrArchiveUnavailable, err)
	}
	if n != wantSize {
		return fmt.Errorf("%w: read-back size mismatch", ErrArchiveCorrupt)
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
	maxBytes := s.maxArchiveSegmentBytes()
	if manifest.SizeBytes <= 0 {
		return nil, fmt.Errorf("%w: invalid manifest size %d", ErrArchiveCorrupt, manifest.SizeBytes)
	}
	if manifest.SizeBytes > maxBytes {
		return nil, fmt.Errorf("%w: declared size %d exceeds limit %d", ErrArchiveTooLarge, manifest.SizeBytes, maxBytes)
	}
	rc, err := s.Blobs.Get(ctx, manifest.BlobKey)
	if err != nil {
		if isBlobNotFound(err) {
			return nil, fmt.Errorf("%w: archive blob missing", ErrArchiveCorrupt)
		}
		return nil, fmt.Errorf("%w: %w", ErrArchiveUnavailable, err)
	}
	defer func() { _ = rc.Close() }()
	raw, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrArchiveUnavailable, err)
	}
	if int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("%w: actual size exceeds limit %d", ErrArchiveTooLarge, maxBytes)
	}
	if int64(len(raw)) < manifest.SizeBytes {
		return nil, fmt.Errorf("%w: archive blob truncated", ErrArchiveCorrupt)
	}
	if int64(len(raw)) > manifest.SizeBytes {
		return nil, fmt.Errorf("%w: archive blob size mismatch", ErrArchiveCorrupt)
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
		uint64(len(seg.GetEvents())) != manifest.ArchivedThroughSeq || !eventlog.Contiguous(seg.GetEvents(), manifest.SessionID, 0) {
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
			d.CapabilityId = disp.GetCapabilityId()
			d.ProjectionSha256 = disp.GetProjectionSha256()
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
