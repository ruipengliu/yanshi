package httpapi

import (
	"net/http"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
)

const (
	defaultMaxRateBuckets = 65_536
	streamPattern         = "GET /v2/sessions/{id}/stream"
	eventsPattern         = "GET /v2/sessions/{id}/events"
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
	tokens float64
	last   time.Time
}

// RateLimiter 在鉴权后执行按业务线/EndUser 的请求限流与并发长连接数限制。
type RateLimiter struct {
	cfg     RateLimitConfig
	now     func() time.Time
	mu      sync.Mutex
	users   map[string]*tokenBucket
	lines   map[string]*tokenBucket
	streams map[string]int
}

// NewRateLimiter 构造线程安全的有界网关限流器。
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
	return &RateLimiter{
		cfg:     cfg,
		now:     now,
		users:   make(map[string]*tokenBucket),
		lines:   make(map[string]*tokenBucket),
		streams: make(map[string]int),
	}
}

func (l *RateLimiter) allowLocked(m map[string]*tokenBucket, key string, rps float64, burst int, now time.Time) bool {
	if rps <= 0 {
		return true
	}
	b, ok := m[key]
	if !ok {
		if len(m) >= l.cfg.MaxBuckets {
			// 有界内存保护：满时清空重新计桶，防止高基数键耗尽内存。
			clear(m)
		}
		b = &tokenBucket{tokens: float64(burst), last: now}
		m[key] = b
	} else {
		elapsed := now.Sub(b.last).Seconds()
		if elapsed > 0 {
			b.tokens = min(float64(burst), b.tokens+elapsed*rps)
			b.last = now
		}
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// Acquire 校验令牌桶与并发流额度，并返回一个在流式请求结束时必须调用的释放函数。
func (l *RateLimiter) Acquire(businessLine, endUser string, isStream bool) (func(), bool) {
	if l == nil {
		return func() {}, true
	}
	userKey := businessLine + "\x00" + endUser
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.allowLocked(l.lines, businessLine, l.cfg.LineRPS, l.cfg.LineBurst, now) {
		return nil, false
	}
	if endUser != "" && !l.allowLocked(l.users, userKey, l.cfg.UserRPS, l.cfg.UserBurst, now) {
		return nil, false
	}
	if isStream && endUser != "" && l.cfg.MaxUserStreams > 0 {
		if l.streams[userKey] >= l.cfg.MaxUserStreams {
			return nil, false
		}
		if len(l.streams) >= l.cfg.MaxBuckets {
			if _, exists := l.streams[userKey]; !exists {
				return nil, false
			}
		}
		l.streams[userKey]++
		var once sync.Once
		return func() {
			once.Do(func() {
				l.mu.Lock()
				if n := l.streams[userKey]; n <= 1 {
					delete(l.streams, userKey)
				} else {
					l.streams[userKey] = n - 1
				}
				l.mu.Unlock()
			})
		}, true
	}
	return func() {}, true
}

func (s *Server) rateLimit(pattern string, next http.HandlerFunc) http.HandlerFunc {
	if s.RateLimiter == nil {
		return next
	}
	isStream := pattern == streamPattern || pattern == eventsPattern
	return func(w http.ResponseWriter, r *http.Request) {
		p, _ := auth.FromContext(r.Context())
		release, ok := s.RateLimiter.Acquire(p.BusinessLine, p.EndUser, isStream)
		if !ok {
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusTooManyRequests, errorResponse{Error: "rate_limited", Code: codeRateLimited})
			return
		}
		defer release()
		next(w, r)
	}
}
