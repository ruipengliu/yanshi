// Package artifact 存储 Session 的工件：元数据（MetaStore）与字节内容（BlobStore）分离。
package artifact

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

var (
	ErrNotFound     = tracing.NewError("artifact_not_found", "artifact: not found")
	ErrUnavailable  = tracing.NewError("artifact_unavailable", "artifact: content store unavailable")
	ErrTooLarge     = tracing.NewError("artifact_too_large", "artifact: too large")
	ErrReservedType = tracing.NewError("artifact_reserved_type", "artifact: reserved media type")
)

// Scheme 是 Media.uri 中引用工件的前缀。
const Scheme = "artifact://"

func URI(id string) string { return Scheme + id }

// ParseURI 从 "artifact://<id>" 中取出 ID。
func ParseURI(uri string) (string, bool) {
	id, ok := strings.CutPrefix(uri, Scheme)
	return id, ok && id != ""
}

const (
	PurgeActive  = "active"
	PurgeBlocked = "blocked"
	PurgePurged  = "purged"
)

type Meta struct {
	ID         string
	SessionID  string
	Name       string
	MimeType   string
	Size       int64
	SHA256     string
	CreatedAt  time.Time
	BlockedAt  time.Time
	PurgeState string
}

// Blocked 报告工件是否已封读或清除。清理路径仍能读取它的元数据。
func (m *Meta) Blocked() bool {
	return m != nil && (!m.BlockedAt.IsZero() || m.PurgeState == PurgeBlocked || m.PurgeState == PurgePurged)
}

// Block 返回引用该工件的内容块。
func (m *Meta) Block() *v2.ContentBlock {
	var size uint64
	if m.Size > 0 {
		size = uint64(m.Size)
	}
	return &v2.ContentBlock{Kind: &v2.ContentBlock_Media{Media: &v2.Media{
		Uri: URI(m.ID), MimeType: m.MimeType, Name: m.Name, Size: size,
	}}}
}

// Describe 把 Media 呈现为给模型看的一行文本。
func Describe(m *v2.Media) string { return model.DescribeMedia(m) }

func HumanSize(n int64) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}

type MetaStore interface {
	Create(ctx context.Context, m *Meta) error
	Get(ctx context.Context, sessionID, id string) (*Meta, error)
	// Lookup 只用于尚不知道 Session 的入口；读取后仍须按真实 Session 鉴权。
	Lookup(ctx context.Context, id string) (*Meta, error)
	// List 返回 Session 的全部工件，按创建时间排序。
	List(ctx context.Context, sessionID string) ([]*Meta, error)
	BlockSession(ctx context.Context, sessionID string, at time.Time) error
	// Delete 删除元数据；不存在时不报错。
	Delete(ctx context.Context, sessionID, id string) error
}

type BlobStore interface {
	Put(ctx context.Context, key string, r io.Reader) error
	// Get 返回内容；不存在时返回 ErrNotFound。
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	// Copy 把 src 的内容复制到 dst（委托交接）；src 不存在时返回 ErrNotFound。对象存储用服务端复制，
	// 其余实现流式复制；失败时不留下部分写入的 dst。
	Copy(ctx context.Context, src, dst string) error
	Delete(ctx context.Context, key string) error
}

// DefaultMaxSize 是单个工件的大小上限。
const DefaultMaxSize = 512 << 20

type Service struct {
	// Deletions 非 nil 时，上传后复查删除记录。
	Deletions lifecycle.Deletions
	Meta      MetaStore
	Blobs     BlobStore
	IDs       ids.Generator
	Clock     clock.Clock
	MaxSize   int64
}

// limitReader 在超过上限时返回 ErrTooLarge，而不是静默截断。
type limitReader struct {
	r    io.Reader
	left int64
}

func (l *limitReader) Read(p []byte) (int, error) {
	if l.left <= 0 {
		var one [1]byte
		n, err := l.r.Read(one[:])
		if n > 0 {
			return 0, ErrTooLarge
		}
		// 读到上限还不能断言文件完整。保留暂时无数据与传输失败。
		return 0, err
	}
	if int64(len(p)) > l.left {
		p = p[:l.left]
	}
	n, err := l.r.Read(p)
	l.left -= int64(n)
	return n, err
}

// Put 写入一个新工件。mimeType 为空时按文件名扩展名、再按内容推断。
func (s *Service) Put(ctx context.Context, sessionID, name, mimeType string, r io.Reader) (*Meta, error) {
	if s.Blobs == nil {
		return nil, ErrUnavailable
	}
	if sessionID == "" {
		return nil, errors.New("artifact: session is required")
	}
	name = path.Base(strings.ReplaceAll(name, "\\", "/"))
	if name == "." || name == "/" {
		name = "file"
	}
	br := bufio.NewReader(r)
	if mimeType == "" {
		mimeType = mime.TypeByExtension(path.Ext(name))
	}
	if mimeType == "" {
		head, _ := br.Peek(512)
		mimeType = http.DetectContentType(head)
	}
	if reservedMediaType(mimeType) {
		return nil, ErrReservedType
	}
	max := s.MaxSize
	if max == 0 {
		max = DefaultMaxSize
	}
	id, err := s.IDs.ForSession("art", sessionID)
	if err != nil {
		return nil, err
	}
	m := &Meta{ID: id, SessionID: sessionID, Name: name, MimeType: mimeType, CreatedAt: s.Clock.Now(), PurgeState: PurgeActive}
	h := sha256.New()
	counter := &countWriter{}
	body := io.TeeReader(&limitReader{r: br, left: max}, io.MultiWriter(h, counter))
	if err := s.Blobs.Put(ctx, m.ID, body); err != nil {
		_ = s.Blobs.Delete(context.WithoutCancel(ctx), m.ID)
		if errors.Is(err, ErrTooLarge) {
			return nil, fmt.Errorf("%w: limit %s", ErrTooLarge, HumanSize(max))
		}
		return nil, err
	}
	m.Size, m.SHA256 = counter.n, hex.EncodeToString(h.Sum(nil))
	if err := s.Meta.Create(ctx, m); err != nil {
		_ = s.Blobs.Delete(context.WithoutCancel(ctx), m.ID)
		return nil, err
	}
	// 先写、后查：上传期间 Session 被删除时撤回。
	gone, err := lifecycle.Recheck(ctx, s.Deletions, sessionID, func(ctx context.Context) error { return s.delete(ctx, sessionID, m.ID) })
	if err != nil && !gone {
		_ = s.delete(context.WithoutCancel(ctx), sessionID, m.ID) // 无法确认时同样撤回：上传失败，客户端重试
	}
	if gone {
		return nil, fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	if err != nil {
		return nil, err
	}
	return m, nil
}

// PutImmutable 供可重放的内部写入使用。同一 Session、文件名、类型和内容只对应一个工件。
// 同键并发写入的字节完全相同，单个请求失败时不能清除另一个请求已提交的对象。
func (s *Service) PutImmutable(ctx context.Context, sid, name, mediaType string, data []byte) (*Meta, error) {
	if s.Blobs == nil {
		return nil, ErrUnavailable
	}
	max := s.MaxSize
	if max == 0 {
		max = DefaultMaxSize
	}
	if int64(len(data)) > max {
		return nil, ErrTooLarge
	}
	name = path.Base(strings.ReplaceAll(name, "\\", "/"))
	sum := sha256.Sum256(data)
	id, err := immutableID(sid, name, mediaType, sum)
	if err != nil {
		return nil, err
	}
	if err := s.checkDeletion(ctx, sid); err != nil {
		return nil, err
	}
	if m, err := s.Meta.Get(ctx, sid, id); err == nil {
		return s.visible(ctx, m)
	} else if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	if err := s.Blobs.Put(ctx, id, bytes.NewReader(data)); err != nil {
		return nil, err
	}
	m := &Meta{ID: id, SessionID: sid, Name: name, MimeType: mediaType, Size: int64(len(data)),
		SHA256: hex.EncodeToString(sum[:]), CreatedAt: s.Clock.Now(), PurgeState: PurgeActive}
	createErr := s.Meta.Create(ctx, m)
	gone, err := lifecycle.Recheck(ctx, s.Deletions, sid, func(ctx context.Context) error { return s.delete(ctx, sid, id) })
	if gone {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if createErr != nil {
		if existing, err := s.stat(ctx, sid, id); err == nil {
			return existing, nil
		}
		return nil, createErr
	}
	return m, nil
}

// Copy 把 srcSession 的工件 srcID 复制为 dstSession 的新工件 dstID（委托交接）：两份各属于自己的
// Session，按 Session 删除互不影响。dstID 由调用方确定性地推导，重复调用返回已有的副本，派发与回写因此幂等。
// 顺序同 Put：先复制内容、再建元数据、再先写后查目标 Session 的删除记录。
func (s *Service) Copy(ctx context.Context, srcSession, srcID, dstSession, dstID string) (*Meta, error) {
	if s.Blobs == nil {
		return nil, ErrUnavailable
	}
	if m, err := s.Meta.Get(ctx, dstSession, dstID); err == nil {
		return s.attachment(ctx, m)
	} else if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	src, err := s.Stat(ctx, srcSession, srcID)
	if err != nil {
		return nil, err
	}
	if err := s.Blobs.Copy(ctx, src.ID, dstID); err != nil {
		_ = s.Blobs.Delete(context.WithoutCancel(ctx), dstID)
		return nil, err
	}
	m := &Meta{ID: dstID, SessionID: dstSession, Name: src.Name, MimeType: src.MimeType, Size: src.Size, SHA256: src.SHA256, CreatedAt: s.Clock.Now(), PurgeState: PurgeActive}
	if err := s.Meta.Create(ctx, m); err != nil {
		// 并发的同一次复制（重复回写）可能刚建好元数据：内容相同，用它。
		if got, gerr := s.Meta.Get(ctx, dstSession, dstID); gerr == nil {
			return s.visible(ctx, got)
		}
		_ = s.Blobs.Delete(context.WithoutCancel(ctx), dstID)
		return nil, err
	}
	gone, err := lifecycle.Recheck(ctx, s.Deletions, dstSession, func(ctx context.Context) error { return s.delete(ctx, dstSession, dstID) })
	if err != nil && !gone {
		_ = s.delete(context.WithoutCancel(ctx), dstSession, dstID) // 无法确认时同样撤回：调用方重试
	}
	if gone {
		return nil, fmt.Errorf("%w: session %s", ErrNotFound, dstSession)
	}
	if err != nil {
		return nil, err
	}
	return m, nil
}

func (s *Service) BlockSession(ctx context.Context, sessionID string) error {
	return s.Meta.BlockSession(ctx, sessionID, s.Clock.Now())
}

// DeleteSession 封读后先删内容，再删元数据，使中途失败时仍能按元数据重试。
func (s *Service) DeleteSession(ctx context.Context, sessionID string) error {
	if err := s.BlockSession(ctx, sessionID); err != nil {
		return err
	}
	list, err := s.Meta.List(ctx, sessionID)
	if err != nil {
		return err
	}
	for _, m := range list {
		if err := s.delete(ctx, sessionID, m.ID); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) delete(ctx context.Context, sessionID, id string) error {
	if s.Blobs == nil {
		return ErrUnavailable
	}
	if err := s.Blobs.Delete(ctx, id); err != nil {
		return err
	}
	return s.Meta.Delete(ctx, sessionID, id)
}

type countWriter struct{ n int64 }

func (c *countWriter) Write(p []byte) (int, error) { c.n += int64(len(p)); return len(p), nil }

type liveMetaStore interface {
	CoversDeletions(lifecycle.Deletions) bool
	GetLive(ctx context.Context, sessionID, id string) (*Meta, error)
	LookupLive(ctx context.Context, id string) (*Meta, error)
}

func (s *Service) liveMeta() liveMetaStore {
	if s.Deletions == nil {
		return nil
	}
	if lm, ok := s.Meta.(liveMetaStore); ok && lm.CoversDeletions(s.Deletions) {
		return lm
	}
	return nil
}

// Lookup 不打开内容；HTTP 必须先核对 Meta.SessionID 对应的真实 Session。
func (s *Service) Lookup(ctx context.Context, id string) (*Meta, error) {
	if lm := s.liveMeta(); lm != nil {
		m, err := lm.LookupLive(ctx, id)
		if err != nil {
			return nil, err
		}
		if m == nil || m.Blocked() || reservedMediaType(m.MimeType) {
			return nil, ErrNotFound
		}
		return m, nil
	}
	m, err := s.Meta.Lookup(ctx, id)
	if err != nil {
		return nil, err
	}
	return s.attachment(ctx, m)
}

func (s *Service) attachment(ctx context.Context, m *Meta) (*Meta, error) {
	if m != nil && reservedMediaType(m.MimeType) {
		return nil, ErrNotFound
	}
	return s.visible(ctx, m)
}

// CheckSource 仅供来源撤回检查，不授予读取或列举内部工件的权限。
func (s *Service) CheckSource(ctx context.Context, id string) error {
	if lm := s.liveMeta(); lm != nil {
		m, err := lm.LookupLive(ctx, id)
		if err != nil {
			return err
		}
		if m == nil || m.Blocked() {
			return ErrNotFound
		}
		return nil
	}
	m, err := s.Meta.Lookup(ctx, id)
	if err != nil {
		return err
	}
	_, err = s.visible(ctx, m)
	return err
}

func (s *Service) Stat(ctx context.Context, sessionID, id string) (*Meta, error) {
	m, err := s.stat(ctx, sessionID, id)
	if err != nil {
		return nil, err
	}
	if reservedMediaType(m.MimeType) {
		return nil, ErrNotFound
	}
	return m, nil
}

func (s *Service) stat(ctx context.Context, sessionID, id string) (*Meta, error) {
	if lm := s.liveMeta(); lm != nil {
		m, err := lm.GetLive(ctx, sessionID, id)
		if err != nil {
			return nil, err
		}
		if m == nil || m.SessionID != sessionID || m.ID != id || m.Blocked() {
			return nil, ErrNotFound
		}
		return m, nil
	}
	m, err := s.Meta.Get(ctx, sessionID, id)
	if err != nil {
		return nil, err
	}
	if m == nil || m.SessionID != sessionID || m.ID != id {
		return nil, ErrNotFound
	}
	return s.visible(ctx, m)
}

func (s *Service) checkDeletion(ctx context.Context, sid string) error {
	if s.Deletions == nil {
		return nil
	}
	gone, err := lifecycle.Deleted(ctx, s.Deletions, sid)
	if gone {
		return ErrNotFound
	}
	return err
}

func (s *Service) visible(ctx context.Context, m *Meta) (*Meta, error) {
	if m == nil || m.Blocked() {
		return nil, ErrNotFound
	}
	if err := s.checkDeletion(ctx, m.SessionID); err != nil {
		return nil, err
	}
	return m, nil
}

func (s *Service) Open(ctx context.Context, sessionID, id string) (*Meta, io.ReadCloser, error) {
	return s.openWithLimit(ctx, sessionID, id, -1, "")
}

// OpenMax 在单次前置 Stat 中检查体积上限与可选摘要；超出上限或摘要不匹配时不打开底层对象存储并返回 rc == nil。
// 读后仍复查一次 Stat，保持与 Open 相同的封读与删除屏障语义。
func (s *Service) OpenMax(ctx context.Context, sessionID, id string, maxBytes int64, wantSHA256 string) (*Meta, io.ReadCloser, error) {
	return s.openWithLimit(ctx, sessionID, id, maxBytes, wantSHA256)
}

func (s *Service) openWithLimit(ctx context.Context, sessionID, id string, maxBytes int64, wantSHA256 string) (*Meta, io.ReadCloser, error) {
	m, err := s.Stat(ctx, sessionID, id)
	if err != nil {
		return nil, nil, err
	}
	if maxBytes >= 0 && m.Size > maxBytes {
		return m, nil, nil
	}
	if wantSHA256 != "" && m.SHA256 != wantSHA256 {
		return m, nil, nil
	}
	if s.Blobs == nil {
		return nil, nil, ErrUnavailable
	}
	rc, err := s.Blobs.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	m, err = s.Stat(ctx, sessionID, id)
	if err != nil {
		_ = rc.Close()
		return nil, nil, err
	}
	return m, rc, nil
}

func (s *Service) List(ctx context.Context, sessionID string) ([]*Meta, error) {
	list, err := s.Meta.List(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if err := s.checkDeletion(ctx, sessionID); err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return slices.DeleteFunc(list, func(m *Meta) bool { return m.Blocked() || reservedMediaType(m.MimeType) }), nil
}

func immutableID(sid, name, mediaType string, sum [sha256.Size]byte) (string, error) {
	token := sha256.Sum256([]byte(fmt.Sprintf("immutable:%q:%q:%q:%x", sid, name, mediaType, sum)))
	return ids.WithSession("art", hex.EncodeToString(token[:16]), sid)
}

// 精确恢复数据随会话删除和封读，不作为普通附件列出、下载或跨会话复制。
const exactSnapshotType = "application/vnd.yanshi.exact-snapshot"
const exactSnapshotName = "exact-snapshot"

func reservedMediaType(value string) bool {
	kind, _, _ := strings.Cut(value, ";")
	return strings.EqualFold(strings.TrimSpace(kind), exactSnapshotType)
}

func (s *Service) PutExactSnapshot(ctx context.Context, sid string, data []byte) (string, error) {
	m, err := s.PutImmutable(ctx, sid, exactSnapshotName, exactSnapshotType, data)
	if err != nil {
		return "", err
	}
	return URI(m.ID), nil
}

// StatSnapshot 仅用于执行快照引用，兼容外部循环原有的普通工件。
func (s *Service) StatSnapshot(ctx context.Context, sid, id string) (*Meta, error) {
	m, err := s.stat(ctx, sid, id)
	if err != nil || !reservedMediaType(m.MimeType) {
		return m, err
	}
	digest, err := hex.DecodeString(m.SHA256)
	if err != nil || len(digest) != sha256.Size || m.Name != exactSnapshotName || m.MimeType != exactSnapshotType || m.Size <= 0 || m.Size > DefaultMaxSize {
		return nil, ErrNotFound
	}
	want, err := immutableID(sid, exactSnapshotName, exactSnapshotType, [sha256.Size]byte(digest))
	if err != nil || want != id {
		return nil, ErrNotFound
	}
	return m, nil
}

// ReadExactSnapshot 只恢复内核写入的内容。读取后复查封读和墓碑，避免将已撤回的字节交给循环。
func (s *Service) ReadExactSnapshot(ctx context.Context, sid, ref string) ([]byte, error) {
	id, ok := ParseURI(ref)
	if !ok {
		return nil, ErrNotFound
	}
	m, err := s.StatSnapshot(ctx, sid, id)
	if err != nil {
		return nil, err
	}
	if m.MimeType != exactSnapshotType {
		return nil, ErrNotFound
	}
	if s.Blobs == nil {
		return nil, ErrUnavailable
	}
	rc, err := s.Blobs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(io.LimitReader(rc, m.Size+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != m.Size || fmt.Sprintf("%x", sha256.Sum256(data)) != m.SHA256 {
		return nil, errors.New("artifact: invalid exact snapshot")
	}
	if _, err := s.StatSnapshot(ctx, sid, id); err != nil {
		return nil, err
	}
	return data, nil
}
