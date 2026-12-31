// Package pglive 提供基于 PostgreSQL 原生 LISTEN/NOTIFY 的跨进程易失实时流总线（spi/livebus.Bus）。
//
// 增量帧仅通过 pg_notify 内存通道广播，不写入 event_notifications 表，避免表膨胀与额外 WAL 放大；
// 超过单条 NOTIFY 字节上限的帧会自动分片并在接收端重组后喂入本地 livebus.LocalBus，由 Gate 保证单调性。
package pglive

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/livebus"
)

const (
	channelPrefix       = "yanshi_live"
	maxNotifyBytes      = 7600
	partChunkBytes      = 4800 // base64 编码后约 6400 字节，留足信封头余量
	maxParts            = 64
	maxPendingReasm     = 1024
	reasmTTL            = 15 * time.Second
	defaultPublishQueue = 2048
	publishTimeout      = 2 * time.Second
	listenBackoffMin    = 200 * time.Millisecond
	listenBackoffMax    = 5 * time.Second
)

// Config 配置基于 PostgreSQL LISTEN/NOTIFY 的跨进程实时流总线。
type Config struct {
	Pool       *pgxpool.Pool
	ListenPool *pgxpool.Pool
	Local      livebus.LocalBus
	Shards     int
	Origin     string
	Logger     *slog.Logger
	// ClosePools 为 true 时，Close 会关闭 Pool 与 ListenPool（由工厂自建连接池时开启）。
	ClosePools bool
}

// Bus 实现 spi/livebus.Bus，本地零延迟扇出并通过 PostgreSQL NOTIFY 跨实例广播。
type Bus struct {
	pool       *pgxpool.Pool
	listenPool *pgxpool.Pool
	local      livebus.LocalBus
	shards     uint32
	origin     string
	logger     *slog.Logger
	closePools bool

	msgSeq atomic.Uint64

	mu     sync.Mutex
	closed bool
	out    chan livebus.Delta

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

var _ livebus.Bus = (*Bus)(nil)

// New 创建并启动后台发送与监听循环。
func New(ctx context.Context, cfg Config) (*Bus, error) {
	if cfg.Pool == nil {
		return nil, errors.New("pglive: pool is required")
	}
	if cfg.Local == nil {
		return nil, errors.New("pglive: local livebus is required")
	}
	listenPool := cfg.ListenPool
	if listenPool == nil {
		listenPool = cfg.Pool
	}
	shards := uint32(1)
	if cfg.Shards > 1 {
		if uint64(cfg.Shards) > math.MaxUint32 {
			shards = math.MaxUint32
		} else {
			shards = uint32(cfg.Shards)
		}
	}
	origin := strings.TrimSpace(cfg.Origin)
	if origin == "" {
		origin = randomOrigin()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	runCtx, cancel := context.WithCancel(ctx)
	b := &Bus{
		pool:       cfg.Pool,
		listenPool: listenPool,
		local:      cfg.Local,
		shards:     shards,
		origin:     origin,
		logger:     logger,
		closePools: cfg.ClosePools,
		out:        make(chan livebus.Delta, defaultPublishQueue),
		cancel:     cancel,
	}
	b.wg.Add(2)
	go b.publishLoop(runCtx)
	go b.listenLoop(runCtx)
	return b, nil
}

// Publish 立即推送至本进程订阅者，并异步非阻塞向同库其他实例广播。
func (b *Bus) Publish(d livebus.Delta) {
	b.local.Publish(d)
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	select {
	case b.out <- d:
	default:
	}
	b.mu.Unlock()
}

// Subscribe 复用本地总线订阅与背压队列，远端实例的增量由监听循环自动汇入本地总线。
func (b *Bus) Subscribe(sessionID string) (<-chan livebus.Delta, func()) {
	return b.local.Subscribe(sessionID)
}

// Close 停止后台广播与监听循环，并在配置 ClosePools 时关闭自建连接池。
func (b *Bus) Close(ctx context.Context) error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.out)
	}
	b.mu.Unlock()
	b.cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		b.wg.Wait()
	}()
	var err error
	select {
	case <-done:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if b.closePools {
		b.pool.Close()
		if b.listenPool != nil && b.listenPool != b.pool {
			b.listenPool.Close()
		}
	}
	return err
}

func (b *Bus) channelFor(sessionID string) string {
	if b.shards <= 1 {
		return channelPrefix
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(sessionID))
	return fmt.Sprintf("%s_%d", channelPrefix, h.Sum32()%b.shards)
}

func (b *Bus) allChannels() []string {
	if b.shards <= 1 {
		return []string{channelPrefix}
	}
	out := make([]string, b.shards)
	for i := range b.shards {
		out[i] = fmt.Sprintf("%s_%d", channelPrefix, i)
	}
	return out
}

type wireEnvelope struct {
	Origin string         `json:"o"`
	Delta  *livebus.Delta `json:"d,omitempty"`
	MsgID  uint64         `json:"m,omitempty"`
	Part   int            `json:"i,omitempty"`
	Total  int            `json:"n,omitempty"`
	Chunk  string         `json:"p,omitempty"`
}

func encodeFrames(origin string, msgID uint64, d livebus.Delta) ([]string, error) {
	// 剥离本进程内部来源字段，跨进程按远端来源处理。
	d.Source = ""
	single, err := json.Marshal(wireEnvelope{Origin: origin, Delta: &d})
	if err != nil {
		return nil, err
	}
	if len(single) <= maxNotifyBytes {
		return []string{string(single)}, nil
	}
	rawDelta, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	total := (len(rawDelta) + partChunkBytes - 1) / partChunkBytes
	if total <= 0 || total > maxParts {
		return nil, errors.New("pglive: delta exceeds max wire size")
	}
	frames := make([]string, 0, total)
	for i := range total {
		start := i * partChunkBytes
		end := min(start+partChunkBytes, len(rawDelta))
		frame, err := json.Marshal(wireEnvelope{
			Origin: origin,
			MsgID:  msgID,
			Part:   i,
			Total:  total,
			Chunk:  base64.RawStdEncoding.EncodeToString(rawDelta[start:end]),
		})
		if err != nil {
			return nil, err
		}
		frames = append(frames, string(frame))
	}
	return frames, nil
}

type reasmKey struct {
	origin string
	msgID  uint64
}

type reasmEntry struct {
	createdAt time.Time
	total     int
	received  int
	parts     [][]byte
}

type reassembler struct {
	pending map[reasmKey]*reasmEntry
}

func newReassembler() *reassembler {
	return &reassembler{pending: make(map[reasmKey]*reasmEntry)}
}

func (r *reassembler) accept(selfOrigin, payload string, now time.Time) (livebus.Delta, bool) {
	var env wireEnvelope
	if err := json.Unmarshal([]byte(payload), &env); err != nil {
		return livebus.Delta{}, false
	}
	if env.Origin == "" || env.Origin == selfOrigin {
		return livebus.Delta{}, false
	}
	if env.Total == 0 {
		if env.Delta == nil || env.Delta.SessionID == "" {
			return livebus.Delta{}, false
		}
		d := *env.Delta
		d.Source = "pglive:" + env.Origin
		return d, true
	}
	if env.Total < 1 || env.Total > maxParts || env.Part < 0 || env.Part >= env.Total || env.MsgID == 0 {
		return livebus.Delta{}, false
	}
	chunk, err := base64.RawStdEncoding.DecodeString(env.Chunk)
	if err != nil {
		return livebus.Delta{}, false
	}
	r.prune(now)
	key := reasmKey{origin: env.Origin, msgID: env.MsgID}
	entry, ok := r.pending[key]
	if !ok {
		if len(r.pending) >= maxPendingReasm {
			return livebus.Delta{}, false
		}
		entry = &reasmEntry{
			createdAt: now,
			total:     env.Total,
			parts:     make([][]byte, env.Total),
		}
		r.pending[key] = entry
	}
	if entry.total != env.Total {
		delete(r.pending, key)
		return livebus.Delta{}, false
	}
	if entry.parts[env.Part] == nil {
		entry.parts[env.Part] = chunk
		entry.received++
	}
	if entry.received < entry.total {
		return livebus.Delta{}, false
	}
	delete(r.pending, key)
	var size int
	for _, p := range entry.parts {
		size += len(p)
	}
	buf := make([]byte, 0, size)
	for _, p := range entry.parts {
		buf = append(buf, p...)
	}
	var d livebus.Delta
	if err := json.Unmarshal(buf, &d); err != nil || d.SessionID == "" {
		return livebus.Delta{}, false
	}
	d.Source = "pglive:" + env.Origin
	return d, true
}

func (r *reassembler) prune(now time.Time) {
	if len(r.pending) == 0 {
		return
	}
	for k, e := range r.pending {
		if now.Sub(e.createdAt) > reasmTTL {
			delete(r.pending, k)
		}
	}
}

func (b *Bus) publishLoop(ctx context.Context) {
	defer b.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case d, ok := <-b.out:
			if !ok {
				return
			}
			frames, err := encodeFrames(b.origin, b.msgSeq.Add(1), d)
			if err != nil {
				continue
			}
			ch := b.channelFor(d.SessionID)
			pctx, cancel := context.WithTimeout(ctx, publishTimeout)
			for _, frame := range frames {
				if _, err := b.pool.Exec(pctx, `SELECT pg_notify($1, $2)`, ch, frame); err != nil {
					if ctx.Err() == nil {
						b.logger.Warn("pglive notify failed", "err_code", tracing.ErrorCode(err))
					}
					break
				}
			}
			cancel()
		}
	}
}

func (b *Bus) listenLoop(ctx context.Context) {
	defer b.wg.Done()
	reasm := newReassembler()
	backoff := listenBackoffMin
	for ctx.Err() == nil {
		err := b.listenOnce(ctx, reasm)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			b.logger.Warn("pglive listener reconnecting", "err_code", tracing.ErrorCode(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, listenBackoffMax)
	}
}

func (b *Bus) listenOnce(ctx context.Context, reasm *reassembler) error {
	conn, err := b.listenPool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer func() {
		// 关闭带 LISTEN 状态的连接，避免污染连接池其他业务连接。
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		_ = conn.Conn().Close(closeCtx)
		cancel()
		conn.Release()
	}()
	for _, ch := range b.allChannels() {
		if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{ch}.Sanitize()); err != nil {
			return err
		}
	}
	for {
		notif, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			return err
		}
		if d, ok := reasm.accept(b.origin, notif.Payload, time.Now()); ok {
			b.local.Publish(d)
		}
	}
}

func randomOrigin() string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	return hex.EncodeToString(raw[:])
}
