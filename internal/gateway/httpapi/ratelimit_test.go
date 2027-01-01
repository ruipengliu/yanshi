package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/spi"
)

func TestRateLimiterTokensAndStreams(t *testing.T) {
	now := time.Unix(1000, 0)
	rl := NewRateLimiter(RateLimitConfig{
		UserRPS:        1,
		UserBurst:      2,
		LineRPS:        10,
		LineBurst:      10,
		MaxUserStreams: 1,
		Now:            func() time.Time { return now },
	})
	rel, ok := rl.acquire("bl", "u1", false)
	if !ok {
		t.Fatal("first request denied")
	}
	rel()
	if _, ok := rl.acquire("bl", "u1", false); !ok {
		t.Fatal("second burst request denied")
	}
	if _, ok := rl.acquire("bl", "u1", false); ok {
		t.Fatal("third request should be rate limited")
	}
	now = now.Add(time.Second)
	sRel, ok := rl.acquire("bl", "u1", true)
	if !ok {
		t.Fatal("refilled stream request denied")
	}
	now = now.Add(10 * time.Second)
	if _, ok := rl.acquire("bl", "u1", true); ok {
		t.Fatal("second concurrent stream should be rejected")
	}
	sRel()
	if rel2, ok := rl.acquire("bl", "u1", true); !ok {
		t.Fatal("stream after release denied")
	} else {
		rel2()
	}

	srv := &Server{RateLimiter: NewRateLimiter(RateLimitConfig{UserRPS: 1, UserBurst: 1, Now: func() time.Time { return now }})}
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
}

func TestRateLimiterLRUEvictionPreservesActiveAttacker(t *testing.T) {
	now := time.Unix(2000, 0)
	b := newLRUBuckets(3)
	if !b.allow("attacker", 1, 1, now) {
		t.Fatal("attacker initial request should pass")
	}
	if b.allow("attacker", 1, 1, now) {
		t.Fatal("attacker second request should be throttled")
	}
	if !b.allow("idle1", 1, 1, now) || !b.allow("idle2", 1, 1, now) {
		t.Fatal("idle keys should pass")
	}
	// 大量新键涌入期间，持续被限流的 attacker 不得被淘汰清零。
	for i := range 200 {
		if b.allow("attacker", 1, 1, now) {
			t.Fatalf("attacker bucket was reset at iteration %d", i)
		}
		key := "flood-" + string(rune('a'+i%26)) + "-" + string(rune('A'+(i/26)%26))
		_ = b.allow(key, 1, 1, now)
	}
	if len(b.items) != 3 {
		t.Fatalf("bucket count = %d, want 3", len(b.items))
	}
	if _, ok := b.items["idle1"]; ok {
		t.Fatal("expected idle1 to be evicted")
	}
}

func TestRateLimiterEventsDoesNotConsumeStreamSlot(t *testing.T) {
	now := time.Unix(3000, 0)
	rl := NewRateLimiter(RateLimitConfig{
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
	rl := NewRateLimiter(RateLimitConfig{
		UserRPS:   1,
		UserBurst: 1,
		Now:       func() time.Time { return now },
	})
	srv := &Server{RateLimiter: rl}
	if !srv.allowModelPrincipal(t.Context(), "bl", "u1") {
		t.Fatal("first model request denied")
	}
	w := httptest.NewRecorder()
	if srv.allowModel(t.Context(), w, "bl", "u1") {
		t.Fatal("second model request should be rate limited")
	}
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "1" {
		t.Fatalf("code=%d retry-after=%q", w.Code, w.Header().Get("Retry-After"))
	}
}

func TestRateLimiterAcquireStreamSharedWithSSE(t *testing.T) {
	rl := NewRateLimiter(RateLimitConfig{
		UserRPS:        10,
		UserBurst:      10,
		MaxUserStreams: 1,
	})
	relWS, ok, err := rl.AcquireStream(t.Context(), spi.TenantContext{BusinessLine: "bl", EndUser: "u1"})
	if err != nil || !ok {
		t.Fatalf("expected first WS stream slot to succeed: ok=%v err=%v", ok, err)
	}
	if _, ok := rl.acquire("bl", "u1", true); ok {
		t.Fatal("SSE stream must be blocked while WS holds the sole user stream slot")
	}
	relWS()
	relSSE, ok := rl.acquire("bl", "u1", true)
	if !ok {
		t.Fatal("SSE stream should succeed after WS releases slot")
	}
	if _, ok, _ := rl.AcquireStream(t.Context(), spi.TenantContext{BusinessLine: "bl", EndUser: "u1"}); ok {
		t.Fatal("WS stream must be blocked while SSE holds the sole user stream slot")
	}
	relSSE()
}
