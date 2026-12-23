package call_test

import (
	"context"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

func startControlledCall(t *testing.T, core *voiceCallEnv, sid string) (*call.Call, modelstream.Key, <-chan *v2.CallEvent) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	events := make(chan *v2.CallEvent, 16)
	c, err := core.Calls.Start(ctx, call.StartRequest{SessionID: sid, CallID: "managed", DeviceID: "phone",
		Features: &v2.StreamFeatures{Version: 1, ReceivedAck: true, RenderedSampleAck: true}},
		func(e *v2.CallEvent) error { events <- e; return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.End(service.CallEndHangup); <-c.Done() })
	ready := waitVoiceEvent(t, events, func(e *v2.CallEvent) bool { return e.GetReady() != nil })
	return c, modelstream.Key{SessionID: sid, Key: ready.GetReady().GetStreamId()}, events
}

func terminationUnknown(t *testing.T, kind modelstream.Kind) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.StreamTerminationUnknown.WithLabelValues(string(kind)).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

func TestCallOwnerCloseSettlesKnown(t *testing.T) {
	for _, reason := range []string{service.CallEndHangup, service.CallEndReplaced, service.CallEndSessionClosed} {
		t.Run(reason, func(t *testing.T) {
			core, _, sid := voiceCallCore(t, nil, wiring.LimitOptions{})
			modelBefore, callBefore := terminationUnknown(t, modelstream.Model), terminationUnknown(t, modelstream.Call)
			c, key, events := startControlledCall(t, core, sid)
			switch reason {
			case service.CallEndHangup:
				c.Control(&v2.CallControl{Action: v2.CallAction_CALL_ACTION_HANGUP})
			case service.CallEndReplaced:
				if _, err := core.Service.StartCall(t.Context(), service.StartCallRequest{SessionID: sid, CallID: "replacement"}); err != nil {
					t.Fatal(err)
				}
			case service.CallEndSessionClosed:
				if err := core.Service.Close(t.Context(), sid, "test", "closed"); err != nil {
					t.Fatal(err)
				}
			}
			ended := waitVoiceEvent(t, events, func(e *v2.CallEvent) bool { return e.GetEnded() != nil })
			if ended.GetEnded().GetReason() != reason {
				t.Fatalf("通话结束原因 = %q，预期 %q", ended.GetEnded().GetReason(), reason)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				row, err := core.Stores.ModelStreams.Get(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				if row.Status != modelstream.Active {
					if row.Status != modelstream.Ended || row.Evidence != modelstream.OwnerClosed || row.Kind != modelstream.Call || row.OwnerEpoch != 1 {
						t.Fatalf("正常结束的模型流终态 %+v", row)
					}
					break
				}
				select {
				case <-ticker.C:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if modelAfter, callAfter := terminationUnknown(t, modelstream.Model), terminationUnknown(t, modelstream.Call); modelAfter != modelBefore || callAfter != callBefore {
				t.Fatalf("正常结束增加未知终止次数，model %v → %v，call %v → %v", modelBefore, modelAfter, callBefore, callAfter)
			}
		})
	}
}

func TestCallStreamLeaseLossUsesConservativeFinal(t *testing.T) {
	core, provider, sid := voiceCallCore(t, nil, wiring.LimitOptions{})
	// 播放窗口仍然开放，只推进模型租约的时钟，末次 ACK 能驱动一次写入判定。
	clk := clock.NewFake(time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC))
	store := modelstream.NewMem(clk)
	core.ModelGateway.Clock = clk
	core.ModelGateway.Streams = store
	core.ModelGateway.StreamLease = time.Minute
	core.Calls.EvidenceWindow = time.Minute
	c, key, events := startControlledCall(t, core, sid)
	provider.Sessions()[0].Emit(
		realtime.Event{Kind: realtime.AssistantAudio, ResponseID: "inflight", Audio: []byte{1, 2}},
		realtime.Event{Kind: realtime.ResponseDone, ResponseID: "inflight"},
	)
	done := waitVoiceEvent(t, events, func(e *v2.CallEvent) bool { return e.GetResponseDone() != nil }).GetResponseDone()
	modelBefore, callBefore := terminationUnknown(t, modelstream.Model), terminationUnknown(t, modelstream.Call)
	clk.Advance(time.Minute)
	if err := core.ModelGateway.ReapStreams(t.Context()); err != nil {
		t.Fatal(err)
	}
	row, err := store.Get(t.Context(), key)
	if err != nil || row.Status != modelstream.Unknown || row.OwnerEpoch != 2 || row.Cancel.Reason != "owner_expired" {
		t.Fatalf("流接管 %+v，错误 %v", row, err)
	}
	if modelAfter, callAfter := terminationUnknown(t, modelstream.Model), terminationUnknown(t, modelstream.Call); modelAfter != modelBefore || callAfter != callBefore+1 {
		t.Fatalf("到期接管计数 model %v → %v，call %v → %v", modelBefore, modelAfter, callBefore, callAfter)
	}
	if !c.PlaybackAck("phone", &v2.PlaybackAck{StreamId: key.Key, Generation: done.GetGeneration(), AckSeq: 1, Final: true,
		ReceivedThrough: proto.Uint64(done.GetTotalSamples()), PlayedThrough: proto.Uint64(done.GetTotalSamples())}) {
		t.Fatal("未能用末次 ACK 唤醒证据提交")
	}
	ended := waitVoiceEvent(t, events, func(e *v2.CallEvent) bool { return e.GetEnded() != nil })
	if got := ended.GetEnded().GetReason(); got != service.CallEndGatewayLost {
		t.Fatalf("通话结束原因 = %q，预期模型租约丢失", got)
	}
	history, err := eventlog.ReadAll(t.Context(), core.Stores.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	var finals []*v2.StreamEvidenceRecorded
	for _, e := range history {
		if f := e.GetStreamEvidenceRecorded(); f != nil && f.GetEndReason() != "" {
			finals = append(finals, f)
		}
	}
	if len(finals) != 1 || finals[0].GetStreamId() != key.Key || !finals[0].GetUpperUnknown() || finals[0].GetGeneration() != 0 ||
		finals[0].PlayedThrough != nil || finals[0].PossiblyPlayedThrough != nil || finals[0].GetEndReason() != service.CallEndGatewayLost {
		t.Fatalf("租约丢失后应仅有保守 FINAL，实际 %v", finals)
	}
}
