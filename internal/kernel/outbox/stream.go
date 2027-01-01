package outbox

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/spi/storage"
)

const Retention = 72 * time.Hour

var (
	ErrInvalid = storage.ErrInvalid
	ErrCursor  = storage.ErrCursor
	ErrScope   = storage.ErrScope
	ErrFilter  = storage.ErrFilter
	ErrEpoch   = storage.ErrEpoch
	ErrExpired = storage.ErrExpired
)

type (
	Request = storage.OutboxRequest
	Page    = storage.OutboxPage
	Stats   = storage.OutboxStats
)

// Reader is the narrow consumer-side view for reading envelopes below the safe watermark.
type Reader interface {
	Read(ctx context.Context, req Request) (Page, error)
	Head(ctx context.Context, req Request) (string, error)
	Subscribe(businessLine string) (<-chan struct{}, func())
}

// Maintainer is the narrow consumer-side view for safe-watermark maintenance and stats.
type Maintainer interface {
	Maintain(ctx context.Context, now func() time.Time, batch int) error
	Stats(ctx context.Context) (Stats, error)
}

// ValidCursorSize 限制存储游标的长度。游标的真实性、世代和保留水位仍由存储核验。
func ValidCursorSize(cursor string) bool { return storage.ValidOutboxCursorSize(cursor) }

// Position 的 Ordinal=0 表示已扫描到 Watermark 的开头；真实行号从 1 起，不能跳过该水位批次。
type Position struct {
	Watermark uint64 `json:"w"`
	Ordinal   uint64 `json:"o"`
}

func (p Position) Before(q Position) bool {
	return p.Watermark < q.Watermark || p.Watermark == q.Watermark && p.Ordinal < q.Ordinal
}

// StreamState 与信封在同一读取快照中取得。Target 在分批清理期间阻止读到残缺历史。
type StreamState struct {
	Epoch  string
	Key    []byte
	Floor  Position
	Target Position
}

type cursor struct {
	Version      int    `json:"v"`
	BusinessLine string `json:"business_line"`
	Epoch        string `json:"stream_epoch"`
	Filter       string `json:"filter_version"`
	Position
}

func NewStreamState() StreamState {
	var b [48]byte
	// 仅在存储创建或显式重建时生成，不消耗 Worker 的确定性 ID 序列。
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return StreamState{Epoch: hex.EncodeToString(b[:16]), Key: slices.Clone(b[16:])}
}

func requestFilter(r Request) string {
	kinds := make([]string, len(r.Kinds))
	for i, k := range r.Kinds {
		kinds[i] = string(k)
	}
	h := sha256.Sum256([]byte("1:" + strings.Join(kinds, ",")))
	return hex.EncodeToString(h[:])
}

func (s StreamState) Start(r Request) (Position, error) {
	floor := s.Floor
	if floor.Before(s.Target) {
		floor = s.Target
	}
	if r.After == "" {
		return floor, nil
	}
	if !ValidCursorSize(r.After) {
		return Position{}, ErrCursor
	}
	body, signature, ok := strings.Cut(r.After, ".")
	b, err := base64.RawURLEncoding.DecodeString(body)
	if !ok || err != nil {
		return Position{}, ErrCursor
	}
	var c cursor
	if json.Unmarshal(b, &c) != nil || c.Version != 1 {
		return Position{}, ErrCursor
	}
	if c.Epoch != s.Epoch {
		return Position{}, ErrEpoch
	}
	mac := hmac.New(sha256.New, s.Key)
	mac.Write(b)
	sig, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil || !hmac.Equal(sig, mac.Sum(nil)) {
		return Position{}, ErrCursor
	}
	if c.BusinessLine != r.BusinessLine {
		return Position{}, ErrScope
	}
	if c.Filter != requestFilter(r) {
		return Position{}, ErrFilter
	}
	if c.Before(floor) {
		return Position{}, ErrExpired
	}
	return c.Position, nil
}

func (s StreamState) Encode(r Request, p Position) string {
	b, _ := json.Marshal(cursor{
		Version:      1,
		BusinessLine: r.BusinessLine,
		Epoch:        s.Epoch,
		Filter:       requestFilter(r),
		Position:     p,
	})
	mac := hmac.New(sha256.New, s.Key)
	mac.Write(b)
	return base64.RawURLEncoding.EncodeToString(b) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
