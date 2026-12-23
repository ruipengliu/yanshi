package call_test

import (
	"context"
	"os"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call"
	"github.com/ruipengliu/yanshi/internal/gateway/call/calltask"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/realtime/volc"
)

func TestCallToolLiveSeeduplex(t *testing.T) {
	key := os.Getenv("VOLC_SPEECH_API_KEY")
	if key == "" || os.Getenv("YANSHI_TEST_VOLC") == "" {
		t.Skip("需要 YANSHI_TEST_VOLC 和 VOLC_SPEECH_API_KEY")
	}
	pcm, err := os.ReadFile("../../platform/realtime/volc/testdata/weather.pcm")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	clk := clock.Real{}
	decSrv := newDoneDeciderServer(t)
	targets, err := target.NewRegistry(&target.Target{
		BusinessLine: "live", ID: "voice", Version: "1", Default: true,
		Decider:               target.DeciderEndpoint{URL: decSrv.URL},
		AllowedRealtimeModels: []string{"volc/1.2.6.1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	gateway := realtime.NewGateway()
	gateway.Register("volc", &volc.Provider{APIKey: key})
	orch := stubVoiceOrchestrator{modelName: "volc/1.2.6.1"}
	stores := wiring.Memory(clk)
	k := wiring.New(stores, wiring.Options{
		Clock:         clk,
		Targets:       targets,
		Models:        wiring.ModelOptions{Realtime: gateway},
		Observability: wiring.ObservabilityOptions{Live: live.NewMemBus()},
	})
	k.Service.RecoverCallTools = func(ctx context.Context, st *session.State, streamID string) (bool, error) {
		return calltask.Recover(ctx, k.Service, st, streamID, orch)
	}
	sid, err := k.Service.Create(ctx, service.CreateRequest{BusinessLine: "live", EndUser: "fixture", TargetID: "voice"})
	if err != nil {
		t.Fatal(err)
	}
	manager := &call.Manager{
		Service:               k.Service,
		Gateway:               k.ModelGateway,
		Orchestrator:          orch,
		AllowedRealtimeModels: k.AllowedRealtimeModels,
		Feed:                  k.FeedSource(),
	}
	audio := make(chan uint64, 256)
	voice, err := manager.Start(ctx, call.StartRequest{SessionID: sid, CallID: "live", DeviceID: "test"},
		func(event *v2.CallEvent) error {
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
	go runtime.New(k.WorkerConfig("worker", workqueue.Pool{}, nil)).Run(ctx)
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
		rows, err := eventlog.ReadAll(ctx, stores.Log, sid, 0)
		if err != nil {
			t.Fatal(err)
		}
		var fact *v2.Event
		var execID, completed string
		for _, e := range rows {
			if e.GetStreamToolRequested() != nil {
				fact = e
			}
			if fact != nil && e.GetEnvelope().GetCausalEventId() == fact.GetId() {
				execID = e.GetInputAccepted().GetExecId()
			}
			if prop := e.GetProposalAccepted(); prop != nil && prop.GetControlKind() == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
				completed = prop.GetExecId()
			}
		}
		if fact != nil && execID != "" && execID == completed {
			want := fact.GetStreamToolRequested().GetGeneration()
			for {
				select {
				case generation := <-audio:
					if generation == want && want != 0 {
						t.Logf("工具事实 %s 完成执行 %s，音频沿用代次 %d", fact.GetId(), execID, want)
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
			t.Fatal("未看到真实工具事实派生并完成执行")
		case <-voice.Done():
			t.Fatal("Call 在工具执行前结束")
		case <-tick.C:
		}
	}
}
