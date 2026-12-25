package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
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
	rel, ok := rl.Acquire("bl", "u1", false)
	if !ok {
		t.Fatal("first request denied")
	}
	rel()
	if _, ok := rl.Acquire("bl", "u1", false); !ok {
		t.Fatal("second burst request denied")
	}
	if _, ok := rl.Acquire("bl", "u1", false); ok {
		t.Fatal("third request should be rate limited")
	}
	now = now.Add(time.Second)
	sRel, ok := rl.Acquire("bl", "u1", true)
	if !ok {
		t.Fatal("refilled stream request denied")
	}
	now = now.Add(10 * time.Second)
	if _, ok := rl.Acquire("bl", "u1", true); ok {
		t.Fatal("second concurrent stream should be rejected")
	}
	sRel()
	if rel2, ok := rl.Acquire("bl", "u1", true); !ok {
		t.Fatal("stream after release denied")
	} else {
		rel2()
	}

	srv := &Server{RateLimiter: NewRateLimiter(RateLimitConfig{UserRPS: 1, UserBurst: 1, Now: func() time.Time { return now }})}
	h := srv.rateLimit("GET /v2/sessions", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	req := httptest.NewRequest(http.MethodGet, "/v2/sessions", nil)
	req = req.WithContext(auth.WithPrincipal(req.Context(), auth.Principal{BusinessLine: "bl", EndUser: "u1"}))
	w1 := httptest.NewRecorder()
	h(w1, req)
	w2 := httptest.NewRecorder()
	h(w2, req)
	if w1.Code != http.StatusOK || w2.Code != http.StatusTooManyRequests {
		t.Fatalf("codes = (%d, %d), want (200, 429)", w1.Code, w2.Code)
	}
}
