package httpapi

import (
	"context"
	"hash/maphash"
	"net/http"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
)

const (
	defaultMaxRateBuckets = 65_536
	rateLimitShards       = 32
	streamPattern         = "GET /v1/sessions/{id}/stream"
)

// RateLimitConfig 配置按业务线和用户的令牌桶速率与并发流上限（0 表示不限）。
type RateLimitConfig struct {
	UserRPS        float64
	UserBurst      int
	LineRPS        float64
	LineBurst      int
	MaxUserStreams int
	MaxBuckets     int
	Now            func() time.Time
}

type tokenBucket struct {
	key    string
	tokens float64
	last   time.Time
	prev   *tokenBucket
	next   *tokenBucket
}

// lruBuckets 是有界双向链表 LRU 令牌桶：满时仅淘汰最久未使用的桶，
// 被持续限流的活跃攻击者每次访问都会移至表头而不会被淘汰清零。
type lruBuckets struct {
	max   int
	items map[string]*tokenBucket
	head  *tokenBucket // MRU
	tail  *tokenBucket // LRU
}

func newLRUBuckets(maxBuckets int) lruBuckets {
	return lruBuckets{
		max:   maxBuckets,
		items: make(map[string]*tokenBucket),
	}
}

func (l *lruBuckets) moveToFront(b *tokenBucket) {
	if l.head == b {
		return
	}
	l.unlink(b)
	l.pushFront(b)
}

func (l *lruBuckets) pushFront(b *tokenBucket) {
	b.prev = nil
	b.next = l.head
	if l.head != nil {
		l.head.prev = b
	} else {
		l.tail = b
	}
	l.head = b
}

func (l *lruBuckets) unlink(b *tokenBucket) {
	if b.prev != nil {
		b.prev.next = b.next
	} else if l.head == b {
		l.head = b.next
	}
	if b.next != nil {
		b.next.prev = b.prev
	} else if l.tail == b {
		l.tail = b.prev
	}
	b.prev, b.next = nil, nil
}

func (l *lruBuckets) allow(key string, rps float64, burst int, now time.Time) bool {
	if rps <= 0 {
		return true
	}
	b, ok := l.items[key]
	if !ok {
		if len(l.items) >= l.max && l.tail != nil {
			victim := l.tail
			l.unlink(victim)
			delete(l.items, victim.key)
		}
		b = &tokenBucket{key: key, tokens: float64(burst), last: now}
		l.items[key] = b
		l.pushFront(b)
	} else {
		elapsed := now.Sub(b.last).Seconds()
		if elapsed > 0 {
			b.tokens = min(float64(burst), b.tokens+elapsed*rps)
			b.last = now
		}
		// 即使当前拒绝，也刷新活跃位置，避免攻击者靠高频泛洪把自己挤出限流表。
		l.moveToFront(b)
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

type rateShard struct {
	mu      sync.Mutex
	users   lruBuckets
	lines   lruBuckets
	streams map[string]int
}

// RateLimiter 在鉴权后执行按业务线/EndUser 的请求限流与并发长连接数限制。
type RateLimiter struct {
	cfg      RateLimitConfig
	now      func() time.Time
	seed     maphash.Seed
	perShard int
	shards   [rateLimitShards]rateShard
}

// NewRateLimiter 构造线程安全的有界分片 LRU 网关限流器。
func NewRateLimiter(cfg RateLimitConfig) *RateLimiter {
	if cfg.MaxBuckets <= 0 {
		cfg.MaxBuckets = defaultMaxRateBuckets
	}
	if cfg.UserRPS > 0 && cfg.UserBurst <= 0 {
		cfg.UserBurst = max(int(cfg.UserRPS), 1)
	}
	if cfg.LineRPS > 0 && cfg.LineBurst <= 0 {
		cfg.LineBurst = max(int(cfg.LineRPS), 1)
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	perShard := max(1, cfg.MaxBuckets/rateLimitShards)
	rl := &RateLimiter{
		cfg:      cfg,
		now:      now,
		seed:     maphash.MakeSeed(),
		perShard: perShard,
	}
	for i := range rl.shards {
		rl.shards[i] = rateShard{
			users:   newLRUBuckets(perShard),
			lines:   newLRUBuckets(perShard),
			streams: make(map[string]int),
		}
	}
	return rl
}

func (l *RateLimiter) shardIndex(key string) int {
	return int(maphash.String(l.seed, key) & (rateLimitShards - 1))
}

func (l *RateLimiter) acquireStreamLocked(us *rateShard, userKey string) (func(), bool) {
	if l.cfg.MaxUserStreams <= 0 {
		return func() {}, true
	}
	if us.streams[userKey] >= l.cfg.MaxUserStreams {
		return nil, false
	}
	if len(us.streams) >= l.perShard {
		if _, exists := us.streams[userKey]; !exists {
			return nil, false
		}
	}
	us.streams[userKey]++
	var once sync.Once
	return func() {
		once.Do(func() {
			us.mu.Lock()
			if n := us.streams[userKey]; n <= 1 {
				delete(us.streams, userKey)
			} else {
				us.streams[userKey] = n - 1
			}
			us.mu.Unlock()
		})
	}, true
}

// AcquireStream 仅为持久流（SSE 或 WebSocket）占用单用户并发流槽位，不消耗请求令牌。
func (l *RateLimiter) AcquireStream(businessLine, endUser string) (func(), bool) {
	if l == nil || endUser == "" || l.cfg.MaxUserStreams <= 0 {
		return func() {}, true
	}
	userKey := businessLine + "\x00" + endUser
	us := &l.shards[l.shardIndex(userKey)]
	us.mu.Lock()
	defer us.mu.Unlock()
	return l.acquireStreamLocked(us, userKey)
}

// Acquire 校验令牌桶与并发流额度，并返回一个在流式请求结束时必须调用的释放函数。
func (l *RateLimiter) Acquire(businessLine, endUser string, isStream bool) (func(), bool) {
	if l == nil {
		return func() {}, true
	}
	now := l.now()
	if l.cfg.LineRPS > 0 {
		ls := &l.shards[l.shardIndex(businessLine)]
		ls.mu.Lock()
		ok := ls.lines.allow(businessLine, l.cfg.LineRPS, l.cfg.LineBurst, now)
		ls.mu.Unlock()
		if !ok {
			return nil, false
		}
	}
	if endUser == "" {
		return func() {}, true
	}
	userKey := businessLine + "\x00" + endUser
	us := &l.shards[l.shardIndex(userKey)]
	us.mu.Lock()
	defer us.mu.Unlock()
	if !us.users.allow(userKey, l.cfg.UserRPS, l.cfg.UserBurst, now) {
		return nil, false
	}
	if isStream {
		return l.acquireStreamLocked(us, userKey)
	}
	return func() {}, true
}

// Limiter 抽象网关请求限流与持久流（SSE / WebSocket）并发槽位控制。
// 内置 *RateLimiter 与外部分布式 spi/ratelimit.Limiter 适配器均实现此接口。
type Limiter interface {
	Acquire(businessLine, endUser string, isStream bool) (func(), bool)
	AcquireStream(businessLine, endUser string) (func(), bool)
}

// ContextLimiter 是支持请求上下文传递的可选扩展限流接口（例如 Redis / 远端限流服务）。
type ContextLimiter interface {
	Limiter
	AcquireContext(ctx context.Context, businessLine, endUser string, isStream bool) (func(), bool)
	AcquireStreamContext(ctx context.Context, businessLine, endUser string) (func(), bool)
}

func (s *Server) rateLimit(pattern string, next http.HandlerFunc) http.HandlerFunc {
	if s.RateLimiter == nil {
		return next
	}
	// GET /v1/sessions/{id}/events 立即返回 JSON 快照，仅持久 SSE 流占用并发流槽位。
	isStream := pattern == streamPattern
	return func(w http.ResponseWriter, r *http.Request) {
		p, _ := auth.FromContext(r.Context())
		var release func()
		var ok bool
		if cl, hasCtx := s.RateLimiter.(ContextLimiter); hasCtx {
			release, ok = cl.AcquireContext(r.Context(), p.BusinessLine, p.EndUser, isStream)
		} else {
			release, ok = s.RateLimiter.Acquire(p.BusinessLine, p.EndUser, isStream)
		}
		if !ok {
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusTooManyRequests, newErrorResponse("rate_limited", codeRateLimited, ""))
			return
		}
		defer release()
		next(w, r)
	}
}

func (s *Server) allowModelPrincipal(ctx context.Context, businessLine, endUser string) bool {
	if s.RateLimiter == nil {
		return true
	}
	var release func()
	var ok bool
	if cl, hasCtx := s.RateLimiter.(ContextLimiter); hasCtx {
		release, ok = cl.AcquireContext(ctx, businessLine, endUser, false)
	} else {
		release, ok = s.RateLimiter.Acquire(businessLine, endUser, false)
	}
	if ok {
		release()
	}
	return ok
}

func (s *Server) allowModel(ctx context.Context, w http.ResponseWriter, businessLine, endUser string) bool {
	if s.allowModelPrincipal(ctx, businessLine, endUser) {
		return true
	}
	w.Header().Set("Retry-After", "1")
	writeJSON(w, http.StatusTooManyRequests, newErrorResponse("rate_limited", codeRateLimited, ""))
	return false
}
