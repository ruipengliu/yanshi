package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/platform/ratelimit"
	"github.com/ruipengliu/yanshi/spi"
)

func TestRateLimitHTTPMiddlewareReturns429(t *testing.T) {
	now := time.Unix(1000, 0)
	srv := &Server{RateLimiter: ratelimit.New(ratelimit.Config{UserRPS: 1, UserBurst: 1, Now: func() time.Time { return now }})}
	h := srv.rateLimit("GET /v1/sessions", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	req := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	req = req.WithContext(auth.WithPrincipal(req.Context(), auth.Principal{BusinessLine: "bl", EndUser: "u1"}))
	w1 := httptest.NewRecorder()
	h(w1, req)
	w2 := httptest.NewRecorder()
	h(w2, req)
	if w1.Code != http.StatusOK || w2.Code != http.StatusTooManyRequests {
		t.Fatalf("codes = (%d, %d), want (200, 429)", w1.Code, w2.Code)
	}
	if w2.Header().Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q, want 1", w2.Header().Get("Retry-After"))
	}
}

func TestRateLimiterEventsDoesNotConsumeStreamSlot(t *testing.T) {
	now := time.Unix(3000, 0)
	rl := ratelimit.New(ratelimit.Config{
		UserRPS:        10,
		UserBurst:      10,
		MaxUserStreams: 1,
		Now:            func() time.Time { return now },
	})
	srv := &Server{RateLimiter: rl}
	eventsH := srv.rateLimit("GET /v1/sessions/{id}/events", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	streamH := srv.rateLimit("GET /v1/sessions/{id}/stream", func(w http.ResponseWriter, _ *http.Request) {
		// 模拟并发持有一个 SSE 连接时发起 /events。
		er := httptest.NewRequest(http.MethodGet, "/v1/sessions/s1/events", nil)
		er = er.WithContext(auth.WithPrincipal(er.Context(), auth.Principal{BusinessLine: "bl", EndUser: "u1"}))
		ew := httptest.NewRecorder()
		eventsH(ew, er)
		if ew.Code != http.StatusOK {
			t.Errorf("/events rejected while stream open: code=%d", ew.Code)
		}
		w.WriteHeader(http.StatusOK)
	})
	sr := httptest.NewRequest(http.MethodGet, "/v1/sessions/s1/stream", nil)
	sr = sr.WithContext(auth.WithPrincipal(sr.Context(), auth.Principal{BusinessLine: "bl", EndUser: "u1"}))
	sw := httptest.NewRecorder()
	streamH(sw, sr)
	if sw.Code != http.StatusOK {
		t.Fatalf("stream code = %d, want 200", sw.Code)
	}
}

func TestModelRoutesExtractTraceAndRateLimit(t *testing.T) {
	now := time.Unix(4000, 0)
	rl := ratelimit.New(ratelimit.Config{
		UserRPS:   1,
		UserBurst: 1,
		Now:       func() time.Time { return now },
	})
	srv := &Server{RateLimiter: rl}
	if !srv.allowPrincipal(t.Context(), "bl", "u1") {
		t.Fatal("first model request denied")
	}
	w := httptest.NewRecorder()
	if srv.allowTenant(t.Context(), w, "bl", "u1") {
		t.Fatal("second model request should be rate limited")
	}
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "1" {
		t.Fatalf("code=%d retry-after=%q", w.Code, w.Header().Get("Retry-After"))
	}
}

func TestRateLimiterAcquireStreamSharedWithSSE(t *testing.T) {
	rl := ratelimit.New(ratelimit.Config{
		UserRPS:        10,
		UserBurst:      10,
		MaxUserStreams: 1,
	})
	srv := &Server{RateLimiter: rl}
	streamH := srv.rateLimit(streamPattern, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	relWS, ok, err := rl.AcquireStream(t.Context(), spi.TenantContext{BusinessLine: "bl", EndUser: "u1"})
	if err != nil || !ok {
		t.Fatalf("expected first WS stream slot to succeed: ok=%v err=%v", ok, err)
	}
	sr := httptest.NewRequest(http.MethodGet, "/v1/sessions/s1/stream", nil)
	sr = sr.WithContext(auth.WithPrincipal(sr.Context(), auth.Principal{BusinessLine: "bl", EndUser: "u1"}))
	sw := httptest.NewRecorder()
	streamH(sw, sr)
	if sw.Code != http.StatusTooManyRequests {
		t.Fatalf("SSE stream must be blocked while WS holds the sole user stream slot, got %d", sw.Code)
	}
	relWS()
	sw2 := httptest.NewRecorder()
	streamH(sw2, sr)
	if sw2.Code != http.StatusOK {
		t.Fatalf("SSE stream should succeed after WS releases slot, got %d", sw2.Code)
	}
}

func TestRateLimiterStreamEnforcesRequestRPS(t *testing.T) {
	now := time.Unix(5000, 0)
	rl := ratelimit.New(ratelimit.Config{
		UserRPS:        1,
		UserBurst:      1,
		MaxUserStreams: 10,
		Now:            func() time.Time { return now },
	})
	srv := &Server{RateLimiter: rl}
	streamH := srv.rateLimit(streamPattern, func(w http.ResponseWriter, _ *http.Request) {
		// 立即返回释放并发流槽位，验证建连 RPS 配额仍能拦截高频重连。
		w.WriteHeader(http.StatusOK)
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/sessions/s1/stream", nil)
	req = req.WithContext(auth.WithPrincipal(req.Context(), auth.Principal{BusinessLine: "bl", EndUser: "u1"}))
	w1 := httptest.NewRecorder()
	streamH(w1, req)
	w2 := httptest.NewRecorder()
	streamH(w2, req)
	if w1.Code != http.StatusOK || w2.Code != http.StatusTooManyRequests {
		t.Fatalf("codes = (%d, %d), want (200, 429)", w1.Code, w2.Code)
	}
	if w2.Header().Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q, want 1", w2.Header().Get("Retry-After"))
	}
}
