package modelgw

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestRealtimeMeterContextUsesLeaseClock(t *testing.T) {
	clk := clock.NewFake(time.Unix(0, 0))
	g := &Gateway{Clock: clk}
	l := &streamLease{}
	until := clk.Now().Add(time.Minute)
	l.until.Store(&until)
	s := &realtimeSession{call: &streamCall{g: g, lease: l}}

	clk.Advance(59 * time.Second)
	before := time.Now()
	ctx, cancel := s.meterContext(t.Context())
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok || deadline.Before(before.Add(time.Second)) || deadline.After(time.Now().Add(time.Second)) {
		t.Fatalf("计量期限 %v，应使用模型租约剩余的一秒", deadline)
	}
	clk.Advance(time.Second)
	expired, stop := s.meterContext(t.Context())
	defer stop()
	if !errors.Is(expired.Err(), context.DeadlineExceeded) {
		t.Fatalf("租约到期后计量上下文 %v", expired.Err())
	}
}
