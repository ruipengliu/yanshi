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
	"slices"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const (
	sealedArchiveSegmentVersion = 1
	// DefaultMaxArchiveSegmentBytes 是单个冷归档段的默认读写硬上限（64 MiB）。
	DefaultMaxArchiveSegmentBytes int64 = 64 << 20
	// DefaultArchiveStageTTL 是冷段上传前的默认 staging 租约时长。
	DefaultArchiveStageTTL = 15 * time.Minute
)

type archiveTooLargeError struct{}

func (archiveTooLargeError) Error() string         { return "session: sealed archive exceeds size limit" }
func (archiveTooLargeError) Unwrap() error         { return ErrArchiveUnavailable }
func (archiveTooLargeError) SafeErrorCode() string { return "archive_too_large" }

// ColdReadRequestError 表示事务内命中已裁剪冷归档，需先退出单会话事务并在锁外水合或预取后重试。
type ColdReadRequestError struct {
	SessionID    string
	After        uint64
	Limit        int
	HydrateState bool
}

func (e *ColdReadRequestError) Error() string {
	return fmt.Sprintf("session: cold history read required outside transaction (after=%d limit=%d)", e.After, e.Limit)
}

type prefetchedColdKey struct{}

type prefetchedColdPage struct {
	sessionID      string
	after          uint64
	limit          int
	coldAnchorThru uint64
	events         []*v1.Event
	anchorEvent    *v1.Event
}

// WithPrefetchedColdPage 将锁外预取的不可变冷区前缀挂载到 ctx，供事务内 ReadHistoryPageInTx 零对象读命中。
func WithPrefetchedColdPage(ctx context.Context, sessionID string, after uint64, limit int, coldAnchorThru uint64, events []*v1.Event) context.Context {
	var anchor *v1.Event
	if n := len(events); n > 0 && events[n-1].GetSeq() == coldAnchorThru {
		anchor = events[n-1]
	}
	return addPrefetchedCold(ctx, prefetchedColdPage{sessionID, after, limit, coldAnchorThru, events, anchor})
}

func addPrefetchedCold(ctx context.Context, entry prefetchedColdPage) context.Context {
	prev, _ := ctx.Value(prefetchedColdKey{}).([]prefetchedColdPage)
	return context.WithValue(ctx, prefetchedColdKey{}, append(slices.Clone(prev), entry))
}

func findPrefetchedColdPage(ctx context.Context, sessionID string, after uint64, limit int) (prefetchedColdPage, bool) {
	entries, _ := ctx.Value(prefetchedColdKey{}).([]prefetchedColdPage)
	for i := len(entries) - 1; i >= 0; i-- {
		if e := entries[i]; e.sessionID == sessionID && e.after == after && e.limit == limit {
			return e, true
		}
	}
	return prefetchedColdPage{}, false
}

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

func (s *Store) nowUTC() time.Time {
	if s != nil && s.Clock != nil {
		return s.Clock.Now().UTC()
	}
	return time.Now().UTC()
}

func isBlobNotFound(err error) bool {
	return errors.Is(err, blob.ErrNotFound) || errors.Is(err, storage.ErrNotFound)
}

// ArchiveBlobKey 生成不含原始会话 ID 的安全对象键（零 PII），兼容 fsblob 与 s3blob。
func ArchiveBlobKey(sessionID string, throughSeq uint64) string {
	return archiveSegmentBlobKey(sessionID, 1, throughSeq)
}

func archiveSegmentBlobKey(sessionID string, fromSeq, toSeq uint64) string {
	sum := sha256.Sum256([]byte(sessionID))
	return fmt.Sprintf("archives/%s/%d-%d-%s.yseg", hex.EncodeToString(sum[:16]), fromSeq, toSeq, rand.Text())
}

func validateArchiveSegments(segs []storage.ArchiveSegment) (uint64, error) {
	var through uint64
	for _, seg := range segs {
		if seg.FromSeq != through+1 || seg.ToSeq < seg.FromSeq || seg.BlobKey == "" || seg.SHA256 == "" || seg.SizeBytes <= 0 {
			return 0, ErrArchiveCorrupt
		}
		through = seg.ToSeq
	}
	return through, nil
}

func validateArchiveManifest(m storage.ArchiveManifest, sessionID string) error {
	if m.SessionID != sessionID || (len(m.Segments) == 0 && m.ArchivedThroughSeq != 0) {
		return ErrArchiveCorrupt
	}
	through, err := validateArchiveSegments(m.Segments)
	if err != nil || through != m.ArchivedThroughSeq {
		return ErrArchiveCorrupt
	}
	return nil
}

func (s *Store) lookupValidManifest(ctx context.Context, sessionID string) (storage.ArchiveManifest, bool, error) {
	m, ok, err := s.Archives.GetManifest(ctx, sessionID)
	if err != nil || !ok {
		return m, false, err
	}
	return m, true, validateArchiveManifest(m, sessionID)
}

func isArchiveCommitRejected(err error) bool {
	return errors.Is(err, storage.ErrConflict) || errors.Is(err, storage.ErrGone) ||
		errors.Is(err, storage.ErrInvalid) || errors.Is(err, storage.ErrNotFound) || errors.Is(err, storage.ErrNotReady)
}

// ArchiveSession 将未封存的增量热区间 [prev+1..throughSeq] 按上限自动拆分为不可变冷段写入对象存储，
// 零旧冷段回读与重写；回读校验 SHA-256 后原子提交冷段清单、推进热锚点快照并裁剪热库前缀。
func (s *Store) ArchiveSession(ctx context.Context, sessionID string, throughSeq uint64) (storage.ArchiveManifest, bool, error) {
	if s.Archives == nil || s.Blobs == nil {
		return storage.ArchiveManifest{}, false, ErrArchiveNotConfigured
	}
	if sessionID == "" || throughSeq == 0 {
		return storage.ArchiveManifest{}, false, fmt.Errorf("%w: invalid archive range", ErrInvalid)
	}
	if s.Deletions != nil {
		if gone, err := lifecycle.Deleted(ctx, s.Deletions, sessionID); err != nil {
			return storage.ArchiveManifest{}, false, err
		} else if gone {
			return storage.ArchiveManifest{}, false, storage.ErrGone
		}
	}
	prev, hasPrev, err := s.lookupValidManifest(ctx, sessionID)
	if err != nil || (hasPrev && prev.ArchivedThroughSeq >= throughSeq) {
		return prev, false, err
	}
	if throughSeq > prev.SafeThroughSeq {
		return storage.ArchiveManifest{}, false, fmt.Errorf("%w: archive seq %d exceeds safe outbox watermark %d", storage.ErrNotReady, throughSeq, prev.SafeThroughSeq)
	}
	deltaEvents, err := s.collectHotRange(ctx, sessionID, prev.ArchivedThroughSeq+1, throughSeq)
	if err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	baseState, existingSnap, aheadSnap, err := s.prepareArchiveAnchorState(ctx, sessionID, prev, hasPrev, throughSeq)
	if err != nil {
		return storage.ArchiveManifest{}, false, err
	}
	maxBytes, committedAny := s.maxArchiveSegmentBytes(), false
	committedManifest := storage.ArchiveManifest{
		SessionID:          sessionID,
		ArchivedThroughSeq: prev.ArchivedThroughSeq,
		SafeThroughSeq:     prev.SafeThroughSeq,
		Segments:           slices.Clone(prev.Segments),
	}
	for pos := 0; pos < len(deltaEvents); {
		now := s.nowUTC()
		n, raw, err := packArchiveSubSegment(sessionID, deltaEvents[pos:], baseState, now, maxBytes)
		if err != nil {
			if committedAny {
				return committedManifest, true, err
			}
			return storage.ArchiveManifest{}, false, err
		}
		sub := deltaEvents[pos : pos+n]
		subFrom, subTo := sub[0].GetSeq(), sub[len(sub)-1].GetSeq()
		anchorSnap, err := resolveAnchorSnapshot(baseState, existingSnap, aheadSnap, sub, subTo)
		if err != nil {
			if committedAny {
				return committedManifest, true, err
			}
			return storage.ArchiveManifest{}, false, err
		}
		if anchorSnap == nil {
			break
		}
		segMeta, err := s.stageUploadAndCommitSegment(ctx, sessionID, subFrom, subTo, raw, now, anchorSnap)
		if err != nil {
			if committedAny {
				return committedManifest, true, err
			}
			return storage.ArchiveManifest{}, false, err
		}
		committedManifest.Segments = append(committedManifest.Segments, segMeta)
		committedManifest.ArchivedThroughSeq = segMeta.ToSeq
		committedAny, pos = true, pos+n
	}
	if !committedAny {
		return storage.ArchiveManifest{}, false, nil
	}
	finalManifest, _, err := s.Archives.GetManifest(ctx, sessionID)
	if err != nil {
		return committedManifest, true, err
	}
	return finalManifest, true, nil
}

func (s *Store) stageUploadAndCommitSegment(ctx context.Context, sessionID string, subFrom, subTo uint64, raw []byte, now time.Time, anchorSnap *v1.SessionSnapshot) (storage.ArchiveSegment, error) {
	cleanup := func(key string) {
		post := context.WithoutCancel(ctx)
		if delErr := s.Blobs.Delete(post, key); delErr == nil || isBlobNotFound(delErr) {
			_ = s.Archives.CompleteArchiveObjectDelete(post, key)
		}
	}
	ttl := DefaultArchiveStageTTL
	if s.ArchiveStageTTL > 0 {
		ttl = s.ArchiveStageTTL
	}
	sum := sha256.Sum256(raw)
	digest, blobKey := hex.EncodeToString(sum[:]), archiveSegmentBlobKey(sessionID, subFrom, subTo)
	if err := s.Archives.StageArchiveObject(ctx, sessionID, blobKey, now, now.Add(ttl)); err != nil {
		return storage.ArchiveSegment{}, err
	}
	if err := s.Blobs.Put(ctx, blobKey, bytes.NewReader(raw)); err != nil {
		cleanup(blobKey)
		return storage.ArchiveSegment{}, fmt.Errorf("%w: put blob: %w", ErrArchiveUnavailable, err)
	}
	if err := s.verifyArchiveBlob(ctx, blobKey, digest, int64(len(raw))); err != nil {
		cleanup(blobKey)
		return storage.ArchiveSegment{}, err
	}
	segMeta := storage.ArchiveSegment{FromSeq: subFrom, ToSeq: subTo, BlobKey: blobKey, SHA256: digest, SizeBytes: int64(len(raw)), SealedAt: now}
	if commitErr := s.Archives.CommitStagedArchiveAndPrune(ctx, sessionID, segMeta, anchorSnap); commitErr != nil {
		if isArchiveCommitRejected(commitErr) {
			post := context.WithoutCancel(ctx)
			if segs, cerr := s.Archives.GetSegments(post, sessionID); cerr == nil && !slices.ContainsFunc(segs, func(g storage.ArchiveSegment) bool { return g.BlobKey == blobKey }) {
				cleanup(blobKey)
			}
		}
		return storage.ArchiveSegment{}, commitErr
	}
	return segMeta, nil
}

func resolveAnchorSnapshot(baseState *State, existingSnap, aheadSnap *v1.SessionSnapshot, sub []*v1.Event, subTo uint64) (*v1.SessionSnapshot, error) {
	if aheadSnap != nil {
		return aheadSnap, nil
	}
	if subTo < baseState.Seq {
		return existingSnap, nil
	}
	for _, ev := range sub {
		if ev.GetSeq() > baseState.Seq {
			if err := replay(baseState, []*v1.Event{ev}); err != nil {
				return nil, err
			}
		}
	}
	return baseState.Snapshot(), nil
}

func (s *Store) collectHotRange(ctx context.Context, sessionID string, fromSeq, throughSeq uint64) ([]*v1.Event, error) {
	want := throughSeq - fromSeq + 1
	out := make([]*v1.Event, 0, min(want, historyPage))
	for after := fromSeq - 1; after < throughSeq; {
		page, err := eventlog.ReadPage(ctx, s.Log, sessionID, after, int(min(throughSeq-after, historyPage)))
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			break
		}
		out, after = append(out, page...), page[len(page)-1].GetSeq()
	}
	if uint64(len(out)) != want || !eventlog.Contiguous(out, sessionID, fromSeq-1) {
		return nil, fmt.Errorf("%w: incomplete hot range [%d..%d]", ErrArchiveCorrupt, fromSeq, throughSeq)
	}
	return out, nil
}

func (s *Store) prepareArchiveAnchorState(ctx context.Context, sessionID string, prev storage.ArchiveManifest, hasPrev bool, throughSeq uint64) (*State, *v1.SessionSnapshot, *v1.SessionSnapshot, error) {
	if !hasPrev {
		return &State{SessionID: sessionID}, nil, nil, nil
	}
	if s.Snapshots != nil {
		snap, err := s.Snapshots.Get(ctx, sessionID)
		if err != nil && !errors.Is(err, ErrSnapshotCorrupt) {
			return nil, nil, nil, err
		}
		if err == nil && usableSnapshot(snap, sessionID) {
			if decoded, decErr := FromSnapshot(snap); decErr == nil {
				switch {
				case snap.GetSeq() >= prev.ArchivedThroughSeq && snap.GetSeq() <= throughSeq:
					return decoded, snap, nil, nil
				case snap.GetSeq() > throughSeq:
					if anchor, aErr := eventlog.ReadPage(ctx, s.Log, sessionID, snap.GetSeq()-1, 1); aErr != nil && !errors.Is(aErr, eventlog.ErrInvalidPage) {
						return nil, nil, nil, aErr
					} else if aErr == nil && len(anchor) == 1 && anchor[0].GetSeq() == snap.GetSeq() {
						return decoded, nil, snap, nil
					}
				}
			}
		}
	}
	st := &State{SessionID: sessionID}
	if _, err := s.walkArchiveSegments(ctx, sessionID, prev.Segments, 0, 0, func(evs []*v1.Event) error { return replay(st, evs) }); err != nil {
		return nil, nil, nil, err
	}
	if st.Seq != prev.ArchivedThroughSeq {
		return nil, nil, nil, fmt.Errorf("%w: archive hydration incomplete", ErrArchiveCorrupt)
	}
	return st, nil, nil, nil
}

func packArchiveSubSegment(sessionID string, events []*v1.Event, baseState *State, now time.Time, maxBytes int64) (int, []byte, error) {
	marshalSub := func(sub []*v1.Event) ([]byte, error) {
		return proto.Marshal(&v1.SealedArchiveSegment{
			SegmentVersion: sealedArchiveSegmentVersion, SessionId: sessionID,
			FromSeq: sub[0].GetSeq(), ToSeq: sub[len(sub)-1].GetSeq(),
			Events: sub, EffectDisclosures: buildEffectDisclosures(baseState, sub), SealedAt: timestamppb.New(now),
		})
	}
	raw, err := marshalSub(events)
	if err != nil || int64(len(raw)) <= maxBytes {
		return len(events), raw, err
	}
	var bestRaw []byte
	bestN := 0
	for lo, hi := 1, len(events)-1; lo <= hi; {
		mid := lo + (hi-lo)/2
		cand, err := marshalSub(events[:mid])
		if err != nil {
			return 0, nil, err
		}
		if int64(len(cand)) <= maxBytes {
			bestN, bestRaw, lo = mid, cand, mid+1
		} else {
			hi = mid - 1
		}
	}
	if bestN == 0 {
		return 0, nil, fmt.Errorf("%w: single event segment exceeds limit %d", ErrArchiveTooLarge, maxBytes)
	}
	return bestN, bestRaw, nil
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

func (h historyLog) ReadCreations(ctx context.Context, ids []string) ([]*v1.Event, error) {
	if _, ok := h.Log.(eventlog.CreationReader); ok {
		if rows, err := eventlog.Creations(ctx, h.Log, ids); !errors.Is(err, eventlog.ErrPruned) && !errors.Is(err, storage.ErrGap) {
			return rows, err
		}
	}
	return eventlog.Creations(ctx, struct{ eventlog.Log }{h}, ids)
}

func (s *Store) readColdPrefix(ctx context.Context, sessionID string, segs []storage.ArchiveSegment, after uint64, limit int) ([]*v1.Event, *v1.Event, error) {
	var cold []*v1.Event
	anchorEv, err := s.walkArchiveSegments(ctx, sessionID, segs, after, limit, func(evs []*v1.Event) error {
		cold = append(cold, evs...)
		return nil
	})
	return cold, anchorEv, err
}

// PrefetchColdHistory 在事务锁外按需校验读取 (after .. after+limit] 冷区前缀并挂载到 ctx。
func (s *Store) PrefetchColdHistory(ctx context.Context, sessionID string, after uint64, limit int) (context.Context, error) {
	if s.Archives == nil {
		return ctx, ErrArchiveNotConfigured
	}
	segs, err := s.Archives.GetSegments(ctx, sessionID)
	if err != nil {
		return ctx, err
	}
	archivedThrough, err := validateArchiveSegments(segs)
	if err != nil {
		return ctx, err
	}
	if len(segs) == 0 || archivedThrough <= after {
		return ctx, eventlog.ErrInvalidPage
	}
	cold, anchorEv, err := s.readColdPrefix(ctx, sessionID, segs, after, limit)
	if err != nil {
		return ctx, err
	}
	return addPrefetchedCold(ctx, prefetchedColdPage{sessionID, after, limit, archivedThrough, cold, anchorEv}), nil
}

// ReadHistoryPage 优先零额外开销直读热库；仅当热读因裁剪前缀返回 ErrInvalidPage 时，
// 才轻量查询冷段元信息并按需回源拼接热尾。
func (s *Store) ReadHistoryPage(ctx context.Context, sessionID string, after uint64, limit int) ([]*v1.Event, error) {
	rows, err := eventlog.ReadPage(ctx, s.Log, sessionID, after, limit)
	if err == nil || !errors.Is(err, eventlog.ErrInvalidPage) || s.Archives == nil {
		return rows, err
	}
	segs, segErr := s.Archives.GetSegments(ctx, sessionID)
	if segErr != nil {
		return nil, segErr
	}
	archivedThrough, valErr := validateArchiveSegments(segs)
	if valErr != nil {
		return nil, valErr
	}
	if len(segs) == 0 || after >= archivedThrough {
		return nil, err
	}
	cold, lastSegLast, coldErr := s.readColdPrefix(ctx, sessionID, segs, after, limit)
	if coldErr != nil {
		return nil, coldErr
	}
	return spliceColdWithHotTail(func(cur uint64, lim int) ([]*v1.Event, error) {
		return eventlog.ReadPage(ctx, s.Log, sessionID, cur, lim)
	}, cold, archivedThrough, lastSegLast, limit)
}

func (s *Store) walkArchiveSegments(ctx context.Context, sessionID string, segs []storage.ArchiveSegment, after uint64, limit int, fn func([]*v1.Event) error) (*v1.Event, error) {
	idx := sort.Search(len(segs), func(i int) bool { return segs[i].ToSeq > after })
	var lastSegLast *v1.Event
	taken, cur := 0, after
	for i := idx; i < len(segs) && (limit <= 0 || taken < limit); i++ {
		segMeta := segs[i]
		seg, err := s.loadArchiveSegment(ctx, sessionID, segMeta)
		if err != nil {
			return nil, err
		}
		evs := seg.GetEvents()
		sub := evs[cur-(segMeta.FromSeq-1):]
		if limit > 0 && len(sub) > limit-taken {
			sub = sub[:limit-taken]
		}
		if err := fn(sub); err != nil {
			return nil, err
		}
		taken, cur = taken+len(sub), cur+uint64(len(sub))
		if i == len(segs)-1 {
			lastSegLast = evs[len(evs)-1]
		}
	}
	return lastSegLast, nil
}

func spliceColdWithHotTail(readHot func(uint64, int) ([]*v1.Event, error), cold []*v1.Event, anchor uint64, anchorEv *v1.Event, limit int) ([]*v1.Event, error) {
	if limit > 0 && len(cold) == limit && anchorEv == nil {
		if hotAnchor, err := readHot(anchor-1, 1); err != nil {
			return nil, err
		} else if len(hotAnchor) == 0 {
			return nil, ErrGone
		}
		return cold, nil
	}
	out := slices.Clone(cold)
	err := streamHotTail(readHot, anchor, anchorEv, limit, len(cold), func(evs []*v1.Event) error {
		out = append(out, evs...)
		return nil
	})
	return out, err
}

func streamHotTail(readHot func(uint64, int) ([]*v1.Event, error), anchor uint64, anchorEv *v1.Event, limit, coldLen int, fn func([]*v1.Event) error) error {
	for cur, first := anchor-1, true; ; first = false {
		lim := historyPage
		if limit > 0 {
			lim = limit - coldLen + 1
		}
		page, err := readHot(cur, lim)
		if err != nil {
			return err
		}
		origLen := len(page)
		if first {
			if origLen == 0 {
				return ErrGone
			}
			if anchorEv != nil && !proto.Equal(page[0], anchorEv) {
				return ErrArchiveCorrupt
			}
			page = page[1:]
		}
		if err := fn(page); err != nil {
			return err
		}
		if limit > 0 || origLen < lim {
			return nil
		}
		cur = page[len(page)-1].GetSeq()
	}
}

func (s *Store) hydrateStateFromArchive(ctx context.Context, sessionID string, segs []storage.ArchiveSegment, archivedThrough uint64) (*State, int, error) {
	st, count := &State{SessionID: sessionID}, 0
	apply := func(evs []*v1.Event) error { count += len(evs); return replay(st, evs) }
	lastSegLast, err := s.walkArchiveSegments(ctx, sessionID, segs, 0, 0, apply)
	if err != nil {
		return nil, 0, err
	}
	err = streamHotTail(func(cur uint64, lim int) ([]*v1.Event, error) {
		return eventlog.ReadPage(ctx, s.Log, sessionID, cur, lim)
	}, archivedThrough, lastSegLast, 0, 0, apply)
	return st, count, err
}

// PurgeArchive 清除会话的全部冷归档对象与清单记录（供 Janitor 删除会话与防复活复查调用）。
func (s *Store) PurgeArchive(ctx context.Context, sessionID string) error {
	if s.Archives == nil {
		return nil
	}
	now := s.nowUTC()
	objs, err := s.Archives.FenceSessionArchiveObjects(ctx, sessionID, now)
	if err != nil {
		return err
	}
	segs, err := s.Archives.GetSegments(ctx, sessionID)
	if err != nil {
		return err
	}
	if (len(objs) > 0 || len(segs) > 0) && s.Blobs == nil {
		return ErrArchiveNotConfigured
	}
	deleted := make(map[string]bool, len(objs)+len(segs))
	var completable []string
	delBlob := func(key string) error {
		if key == "" || deleted[key] {
			return nil
		}
		if err := s.Blobs.Delete(ctx, key); err != nil && !isBlobNotFound(err) {
			return err
		}
		deleted[key] = true
		return nil
	}
	for _, obj := range objs {
		if err := delBlob(obj.BlobKey); err != nil {
			return err
		}
		if obj.BlobKey != "" && !obj.ExpiresAt.After(now) {
			completable = append(completable, obj.BlobKey)
		}
	}
	for _, seg := range segs {
		if err := delBlob(seg.BlobKey); err != nil {
			return err
		}
	}
	if err := s.Archives.DeleteSession(ctx, sessionID); err != nil {
		return err
	}
	for _, key := range completable {
		if err := s.Archives.CompleteArchiveObjectDelete(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// ReconcileArchiveObjects 回收已过期 staging 与待删除 obsolete 冷归档对象。
func (s *Store) ReconcileArchiveObjects(ctx context.Context, limit int) (int, error) {
	if s == nil || s.Archives == nil || s.Blobs == nil {
		return 0, nil
	}
	objs, err := s.Archives.ReclaimableArchiveObjects(ctx, s.nowUTC(), limit)
	if err != nil {
		return 0, err
	}
	var reclaimed int
	var firstErr error
	for _, obj := range objs {
		if err := ctx.Err(); err != nil {
			return reclaimed, err
		}
		err := s.Blobs.Delete(ctx, obj.BlobKey)
		if err == nil || isBlobNotFound(err) {
			err = s.Archives.CompleteArchiveObjectDelete(ctx, obj.BlobKey)
		}
		if err != nil {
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

// ArchiveObjectStats 返回冷归档对象账本的各状态计数；未配置归档存储时返回 ok=false。
func (s *Store) ArchiveObjectStats(ctx context.Context) (storage.ArchiveObjectStats, bool, error) {
	if s == nil || s.Archives == nil {
		return storage.ArchiveObjectStats{}, false, nil
	}
	st, err := s.Archives.ArchiveObjectStats(ctx)
	return st, true, err
}

func (s *Store) getArchiveBlob(ctx context.Context, blobKey string) (io.ReadCloser, error) {
	rc, err := s.Blobs.Get(ctx, blobKey)
	if err != nil {
		if isBlobNotFound(err) {
			return nil, fmt.Errorf("%w: archive blob missing", ErrArchiveCorrupt)
		}
		return nil, fmt.Errorf("%w: %w", ErrArchiveUnavailable, err)
	}
	return rc, nil
}

func (s *Store) verifyArchiveBlob(ctx context.Context, blobKey, wantSHA256 string, wantSize int64) error {
	rc, err := s.getArchiveBlob(ctx, blobKey)
	if err != nil {
		return err
	}
	defer func() { _ = rc.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(rc, wantSize+1))
	if err != nil {
		return fmt.Errorf("%w: verify read-back: %w", ErrArchiveUnavailable, err)
	}
	if n != wantSize || hex.EncodeToString(h.Sum(nil)) != wantSHA256 {
		return fmt.Errorf("%w: read-back verification mismatch", ErrArchiveCorrupt)
	}
	return nil
}

func (s *Store) loadArchiveSegment(ctx context.Context, sessionID string, segMeta storage.ArchiveSegment) (*v1.SealedArchiveSegment, error) {
	if err := txscope.RequireOutside(ctx); err != nil {
		return nil, fmt.Errorf("%w: cold archive blob read forbidden inside transaction: %w", ErrArchiveUnavailable, err)
	}
	if _, err := storage.EnterSessionTxContext(ctx, "_check"); err != nil {
		return nil, fmt.Errorf("%w: cold archive blob read forbidden inside SessionTx", ErrArchiveUnavailable)
	}
	maxBytes := s.maxArchiveSegmentBytes()
	switch {
	case s.Blobs == nil:
		return nil, ErrArchiveUnavailable
	case segMeta.FromSeq == 0 || segMeta.ToSeq < segMeta.FromSeq || segMeta.SizeBytes <= 0:
		return nil, fmt.Errorf("%w: invalid segment metadata", ErrArchiveCorrupt)
	case segMeta.SizeBytes > maxBytes:
		return nil, fmt.Errorf("%w: declared size %d exceeds limit %d", ErrArchiveTooLarge, segMeta.SizeBytes, maxBytes)
	}
	rc, err := s.getArchiveBlob(ctx, segMeta.BlobKey)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	raw, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrArchiveUnavailable, err)
	}
	if int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("%w: actual size exceeds limit %d", ErrArchiveTooLarge, maxBytes)
	}
	sum := sha256.Sum256(raw)
	if int64(len(raw)) != segMeta.SizeBytes || hex.EncodeToString(sum[:]) != segMeta.SHA256 {
		return nil, fmt.Errorf("%w: archive blob integrity mismatch", ErrArchiveCorrupt)
	}
	seg := &v1.SealedArchiveSegment{}
	if err := proto.Unmarshal(raw, seg); err != nil || seg.GetSegmentVersion() != sealedArchiveSegmentVersion ||
		seg.GetSessionId() != sessionID || seg.GetFromSeq() != segMeta.FromSeq || seg.GetToSeq() != segMeta.ToSeq ||
		uint64(len(seg.GetEvents())) != segMeta.ToSeq-segMeta.FromSeq+1 || !eventlog.Contiguous(seg.GetEvents(), sessionID, segMeta.FromSeq-1) {
		return nil, fmt.Errorf("%w: archive segment metadata mismatch", ErrArchiveCorrupt)
	}
	return seg, nil
}

func buildEffectDisclosures(st *State, events []*v1.Event) []*v1.EffectDisclosureDigest {
	byID := map[string]*v1.EffectDisclosureDigest{}
	for _, ev := range events {
		if disp := ev.GetEffectDispatched(); disp != nil && disp.GetEffectId() != "" {
			d := byID[disp.GetEffectId()]
			if d == nil {
				d = &v1.EffectDisclosureDigest{EffectId: disp.GetEffectId(), OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING}
				byID[disp.GetEffectId()] = d
			}
			d.CapabilityId, d.ProjectionSha256 = disp.GetCapabilityId(), disp.GetProjectionSha256()
			d.ParamsSha256, d.ApprovalProofId = disp.GetParamsSha256(), disp.GetApprovalProofId()
		}
		if rec := ev.GetEffectEvidenceRecorded(); rec != nil && rec.GetEffectId() != "" {
			d := byID[rec.GetEffectId()]
			if d == nil {
				d = &v1.EffectDisclosureDigest{EffectId: rec.GetEffectId()}
				byID[rec.GetEffectId()] = d
			}
			d.OutcomeKnowledge = rec.GetOutcomeKnowledge()
		}
	}
	if len(byID) == 0 {
		return nil
	}
	out := make([]*v1.EffectDisclosureDigest, 0, len(byID))
	for id, d := range byID {
		if st != nil {
			if tr, ok := st.EffectStates.Lookup(id); ok && tr.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED &&
				(d.OutcomeKnowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED || d.OutcomeKnowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING) {
				d.OutcomeKnowledge = tr.OutcomeKnowledge
			}
		}
		out = append(out, d)
	}
	slices.SortFunc(out, func(a, b *v1.EffectDisclosureDigest) int { return strings.Compare(a.GetEffectId(), b.GetEffectId()) })
	return out
}
