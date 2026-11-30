package call_test

import (
	"context"
	"os"
	"testing"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/call"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/live"
	"yanshi/internal/model/script"
	"yanshi/internal/realtime"
	"yanshi/internal/realtime/volc"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/workqueue"
)

func TestCallToolLiveSeeduplex(t *testing.T) {
	key := os.Getenv("VOLC_SPEECH_API_KEY")
	if key == "" || os.Getenv("YANSHI_TEST_VOLC") == "" {
		t.Skip("需要 YANSHI_TEST_VOLC 和 VOLC_SPEECH_API_KEY")
	}
	pcm, err := os.ReadFile("../realtime/volc/testdata/weather.pcm")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	clk := clock.Real{}
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "voice", Version: "1", Model: "script/text",
		Call: agentdef.CallConfig{Model: "volc/1.2.6.1", Instructions: "你是简洁的中文语音助手。查询天气时调用工具。"}})
	if err != nil {
		t.Fatal(err)
	}
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, Agents: agents, Model: script.Provider{}, Live: live.NewMemBus()})
	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "live", EndUser: "fixture", Agent: "voice"})
	if err != nil {
		t.Fatal(err)
	}
	gateway := realtime.NewGateway()
	gateway.Register("volc", &volc.Provider{APIKey: key})
	manager := &call.Manager{Service: core.Service, Realtime: gateway, Feed: core.FeedSource()}
	audio := make(chan uint64, 256)
	voice, err := manager.Start(ctx, call.StartRequest{SessionID: sid, CallID: "live", DeviceID: "test"},
		func(event *v1.CallEvent) error {
			if chunk := event.GetAudio(); chunk != nil {
				select {
				case audio <- chunk.GetGeneration():
				default:
				}
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { voice.End(service.CallEndHangup); <-voice.Done() })
	go runtime.New(core.WorkerConfig("worker", workqueue.Pool{}, nil)).Run(ctx)
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for i := 0; i+realtime.FrameBytes <= len(pcm); i += realtime.FrameBytes {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
			voice.Audio(pcm[i : i+realtime.FrameBytes])
		}
	}
	tick.Reset(200 * time.Millisecond)
	for {
		rows, err := eventlog.ReadAll(ctx, core.Stores.Log, sid, 0)
		if err != nil {
			t.Fatal(err)
		}
		var fact *v1.Event
		var run, completed string
		for _, e := range rows {
			if e.GetStreamToolRequested() != nil {
				fact = e
			}
			if fact != nil && e.GetEnvelope().GetCausalEventId() == fact.GetId() {
				run = e.GetRunRequested().GetRunId()
			}
			if end := e.GetRunCompleted(); end != nil {
				completed = end.GetRunId()
			}
		}
		if fact != nil && run != "" && run == completed {
			want := fact.GetStreamToolRequested().GetGeneration()
			for {
				select {
				case generation := <-audio:
					if generation == want && want != 0 {
						t.Logf("工具事实 %s 完成 Run %s，音频沿用代次 %d", fact.GetId(), run, want)
						return
					}
				case <-ctx.Done():
					t.Fatal("工具已执行，缺少沿用工具代次的音频")
				case <-voice.Done():
					t.Fatal("Call 在播出工具回复前结束")
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("未看到真实工具事实派生并完成 Run")
		case <-voice.Done():
			t.Fatal("Call 在工具执行前结束")
		case <-tick.C:
		}
	}
}
