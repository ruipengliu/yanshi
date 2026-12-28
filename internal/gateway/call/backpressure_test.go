package call

import (
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

func TestCallControlInterruptAndHangupNonBlockingOnStalledOut(t *testing.T) {
	ctx := t.Context()
	clk := clock.Real{}
	targets, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl", ID: "a", Version: "1", Default: true,
		Decider:               target.DeciderEndpoint{URL: "https://decider.example"},
		AllowedRealtimeModels: []string{"fixture/voice"},
	})
	if err != nil {
		t.Fatal(err)
	}
	rt := &responseFixture{events: make(chan realtime.Event, 8)}
	gateway := realtime.NewGateway()
	gateway.Register("fixture", responseProvider{rt})
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:         clk,
		Targets:       targets,
		Models:        wiring.ModelOptions{Realtime: gateway},
		Observability: wiring.ObservabilityOptions{Live: live.NewMemBus()},
	})
	sid, err := k.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a"})
	if err != nil {
		t.Fatal(err)
	}

	block := make(chan struct{})
	entered := make(chan struct{}, 1)
	defer close(block)

	m := &Manager{
		Service:               k.Service,
		Gateway:               k.ModelGateway,
		Orchestrator:          cancelStubOrchestrator{},
		AllowedRealtimeModels: k.AllowedRealtimeModels,
		Feed:                  k.FeedSource(),
		EvidenceWindow:        10 * time.Millisecond,
	}
	c, err := m.Start(ctx, StartRequest{SessionID: sid, CallID: "call-bp", DeviceID: "phone"}, func(e *v2.CallEvent) error {
		if e.GetReady() != nil {
			return nil
		}
		select {
		case entered <- struct{}{}:
		default:
		}
		<-block
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// 先制造一条正在阻塞网络写的音频输出，使 sender() 停留在 c.out 内。
	c.assistantAudio(realtime.Event{Kind: realtime.AssistantAudio, ResponseID: "resp_1", Audio: []byte{1, 2, 3, 4}})
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("sender did not enter blocked out callback")
	}

	start := time.Now()
	c.Control(&v2.CallControl{Action: v2.CallAction_CALL_ACTION_INTERRUPT})
	if d := time.Since(start); d >= 100*time.Millisecond {
		t.Fatalf("Control(INTERRUPT) blocked for %v while out was stalled", d)
	}

	start = time.Now()
	c.Control(&v2.CallControl{Action: v2.CallAction_CALL_ACTION_HANGUP})
	if d := time.Since(start); d >= 100*time.Millisecond {
		t.Fatalf("Control(HANGUP) blocked for %v while out was stalled", d)
	}
}
