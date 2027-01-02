package ratelimit

import (
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/spi"
)

func TestLimiterTokensAndStreams(t *testing.T) {
	now := time.Unix(1000, 0)
	rl := New(Config{
		UserRPS:        1,
		UserBurst:      2,
		LineRPS:        10,
		LineBurst:      10,
		MaxUserStreams: 1,
		Now:            func() time.Time { return now },
	})
	tenant := spi.TenantContext{BusinessLine: "bl", EndUser: "u1"}
	if ok, err := rl.AllowRequest(t.Context(), tenant); err != nil || !ok {
		t.Fatalf("first request denied: ok=%v err=%v", ok, err)
	}
	if ok, err := rl.AllowRequest(t.Context(), tenant); err != nil || !ok {
		t.Fatalf("second burst request denied: ok=%v err=%v", ok, err)
	}
	if ok, err := rl.AllowRequest(t.Context(), tenant); err != nil || ok {
		t.Fatalf("third request should be rate limited: ok=%v err=%v", ok, err)
	}
	now = now.Add(time.Second)
	if ok, err := rl.AllowRequest(t.Context(), tenant); err != nil || !ok {
		t.Fatalf("refilled request denied: ok=%v err=%v", ok, err)
	}

	sRel, ok, err := rl.AcquireStream(t.Context(), tenant)
	if err != nil || !ok {
		t.Fatalf("first stream denied: ok=%v err=%v", ok, err)
	}
	now = now.Add(10 * time.Second)
	if _, ok, err := rl.AcquireStream(t.Context(), tenant); err != nil || ok {
		t.Fatalf("second concurrent stream should be rejected: ok=%v err=%v", ok, err)
	}
	sRel()
	if rel2, ok, err := rl.AcquireStream(t.Context(), tenant); err != nil || !ok {
		t.Fatalf("stream after release denied: ok=%v err=%v", ok, err)
	} else {
		rel2()
	}
}

func TestLimiterLRUEvictionPreservesActiveAttacker(t *testing.T) {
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

func TestLimiterSharedStreamSlot(t *testing.T) {
	rl := New(Config{
		UserRPS:        10,
		UserBurst:      10,
		MaxUserStreams: 1,
	})
	tenant := spi.TenantContext{BusinessLine: "bl", EndUser: "u1"}
	relWS, ok, err := rl.AcquireStream(t.Context(), tenant)
	if err != nil || !ok {
		t.Fatalf("expected first WS stream slot to succeed: ok=%v err=%v", ok, err)
	}
	if _, ok, err := rl.AcquireStream(t.Context(), tenant); err != nil || ok {
		t.Fatal("second stream must be blocked while first holds the sole user stream slot")
	}
	relWS()
	relSSE, ok, err := rl.AcquireStream(t.Context(), tenant)
	if err != nil || !ok {
		t.Fatalf("stream should succeed after release: ok=%v err=%v", ok, err)
	}
	if _, ok, err := rl.AcquireStream(t.Context(), tenant); err != nil || ok {
		t.Fatal("concurrent stream must be blocked while SSE holds the sole user stream slot")
	}
	relSSE()
}
