package modelgw_test

import (
	"context"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

type realtimeProvider struct{ session *testRealtimeSession }

func (p realtimeProvider) Open(context.Context, realtime.Config) (realtime.Session, error) {
	return p.session, nil
}

type testRealtimeSession struct {
	realtime.Session
	events chan realtime.Event
	closed chan struct{}
}

func (s *testRealtimeSession) Events() <-chan realtime.Event { return s.events }

func (s *testRealtimeSession) Close() error {
	close(s.closed)
	return nil
}

func TestOpenRealtimeMetersAndCancels(t *testing.T) {
	rt := realtime.NewGateway()
	raw := &testRealtimeSession{events: make(chan realtime.Event, 1), closed: make(chan struct{})}
	rt.Register("p", realtimeProvider{session: raw})
	uses := usage.NewMem()
	g := &modelgw.Gateway{Realtime: rt, Meter: &usage.Meter{Store: uses, Prices: &usage.PriceList{}}}
	a := modelgw.Admission{
		Scope:         usage.Scope{BusinessLine: "biz", SessionID: "session", EndUser: "user"},
		AllowedModels: []string{"p/realtime"}, Stream: modelgw.Stream{Key: "call", SessionID: "session", Generation: 2},
	}
	now := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	s, err := g.OpenRealtime(ctx, a, "p/realtime", realtime.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	raw.events <- realtime.Event{Kind: realtime.UsageReport, Usage: realtime.Usage{InputAudio: 5, OutputText: 3}}
	select {
	case e := <-s.Events():
		if e.Kind != realtime.UsageReport {
			t.Fatalf("用量事件 %v", e.Kind)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	rows, err := uses.Report(ctx, usage.Query{BusinessLine: "biz", GroupBy: usage.ByModel, From: now.Add(-time.Hour), To: now.Add(time.Hour)})
	if err != nil || len(rows) != 1 || rows[0].Calls != 1 || rows[0].InputTokens != 5 || rows[0].OutputTokens != 3 {
		t.Fatalf("实时用量 %v，错误 %v", rows, err)
	}
	if !g.Cancel("call", 2) {
		t.Fatal("找不到实时会话")
	}
	select {
	case <-raw.closed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
