package e2e

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

func goldenPlaybackHistory(t *testing.T) {
	for _, tc := range []struct {
		seed       uint64
		afterDone  time.Duration
		audioFirst bool
	}{
		{seed: 299, afterDone: 299 * time.Millisecond, audioFirst: true},
		{seed: 301, afterDone: 301 * time.Millisecond},
	} {
		t.Run(fmt.Sprintf("interrupt_seed_%d", tc.seed), func(t *testing.T) {
			start := time.Unix(100, 0)
			clk := clock.NewFake(start)
			st := memStores()
			st.clock, st.Stores = clk, wiring.Memory(clk)
			requests := make(chan *model.Request, 4)
			st.onModelRequest = func(req *model.Request) { requests <- req }
			url := instance(t, st, 1, true).URL
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			client := goldenPlaybackClient(ctx, t, url, "phone")
			sid, err := client.CreateSession(ctx, "dev", "")
			goldenMust(t, err)

			media := make(chan *v2.CallEvent, 16)
			cancels := make(chan *v2.StreamCancelled, 4)
			call, err := client.StartCall(ctx, sid, nodesdk.CallHandler{
				RenderedSampleAck: true,
				OnEvent:           func(_ *nodesdk.Call, ev *v2.CallEvent) { media <- ev },
				OnCancelled:       func(_ *nodesdk.Call, ev *v2.StreamCancelled) { cancels <- ev },
			})
			goldenMust(t, err)
			if call.StreamID() == "" {
				t.Fatal("未协商播放证据")
			}
			voice := st.voice.Sessions()[0]
			const responseID = "reply"
			const ahead = "XylophoneAhead 剩余的语音还在播放器队列里"
			text := realtime.Event{Kind: realtime.AssistantText, ResponseID: responseID, Text: ahead, Final: true}
			clk.Advance(5*time.Second - tc.afterDone)
			if !tc.audioFirst {
				voice.Emit(text)
			}
			rng := rand.New(rand.NewPCG(tc.seed, 0))
			samples := make([]uint16, 6)
			for i := 0; i < len(samples); i += 2 {
				pcm := make([]byte, 4)
				for j := range 2 {
					samples[i+j] = uint16(rng.Uint32())
					binary.LittleEndian.PutUint16(pcm[j*2:], samples[i+j])
				}
				voice.Emit(realtime.Event{Kind: realtime.AssistantAudio, ResponseID: responseID, Audio: pcm})
			}
			if tc.audioFirst {
				voice.Emit(text)
			}
			voice.Emit(realtime.Event{Kind: realtime.ResponseDone, ResponseID: responseID})

			var queue []uint16
			var generation uint64
		drain:
			for {
				ev := goldenPlaybackNext(ctx, t, media)
				switch {
				case ev.GetAudio() != nil:
					audio := ev.GetAudio()
					for pcm := audio.GetPcm(); len(pcm) >= 2; pcm = pcm[2:] {
						queue = append(queue, binary.LittleEndian.Uint16(pcm))
					}
				case ev.GetResponseDone() != nil:
					generation = ev.GetResponseDone().GetGeneration()
					break drain
				}
			}
			if len(queue) != len(samples) || generation == 0 {
				t.Fatalf("播放队列长度 = %d，代次 = %d", len(queue), generation)
			}
			for i := range samples {
				if queue[i] != samples[i] {
					t.Fatalf("播放器队列第 %d 个采样与模型不一致", i)
				}
			}
			// 实际播放第一个源采样，后续采样仍在宿主队列里。
			played := queue[:1]
			queue = queue[1:]
			if !call.ReportConsumed(generation, uint64(len(played))) {
				t.Fatal("播放器消费水位未被 SDK 接受")
			}

			read := func() []*v2.Event {
				events, err := eventlog.ReadAll(ctx, st.Log, sid, 0)
				goldenMust(t, err)
				return events
			}
			clk.Advance(tc.afterDone)
			for _, ev := range read() {
				if ev.GetStreamEvidenceRecorded().GetGeneration() == generation {
					t.Error("仍在预计播放时间内，证据窗口却已经结清")
				}
			}
			if clk.Now().Sub(start) != 5*time.Second || len(queue) != 5 {
				t.Fatal("插话未命中第 5 秒仍有积压的切点")
			}
			goldenMust(t, call.Interrupt(ctx))
			stop := goldenPlaybackNext(ctx, t, cancels)
			if stop.GetGeneration() != generation || stop.GetStreamId() != call.StreamID() {
				t.Fatalf("停播目标错误：代次 %d", stop.GetGeneration())
			}
			queue = nil
			if !call.PlaybackStopped(generation) {
				t.Fatal("SDK 未接收清队后的停播报告")
			}
			goldenMust(t, call.Hangup(ctx))
			for goldenPlaybackNext(ctx, t, media).GetEnded() == nil {
			}
			finals := 0
			for _, ev := range read() {
				if f := ev.GetStreamEvidenceRecorded(); f.GetGeneration() == generation {
					finals++
					if f.GetPlayedThrough() > uint64(len(played)) ||
						f.PossiblyPlayedThrough != nil && uint64(len(played)) > f.GetPossiblyPlayedThrough() {
						t.Errorf("播放上下界未覆盖真实消费：下界 %d，真值 %d，上界 %d",
							f.GetPlayedThrough(), len(played), f.GetPossiblyPlayedThrough())
					}
				}
				if tr := ev.GetCallTranscript(); tr.GetCallId() == call.ID() && tr.GetRole() == "assistant" {
					t.Errorf("被打断代次写入了助手转写：seq=%d playback=%s", ev.GetSeq(), tr.GetPlayback())
				}
			}
			if finals != 1 {
				t.Errorf("代次 %d 的 FINAL 数 = %d，预期 1", generation, finals)
			}

			const resume = "恢复后的文字输入"
			_, _, err = client.SubmitText(ctx, sid, resume)
			goldenMust(t, err)
			req := goldenPlaybackNext(ctx, t, requests)
			data, err := json.Marshal(req)
			goldenMust(t, err)
			if !strings.Contains(string(data), resume) {
				t.Error("没有捕获恢复后的 Run 请求")
			}
			if strings.Contains(string(data), "XylophoneAhead") {
				t.Error("恢复后的 Run 请求含有打断前超前生成的文本")
			}

			reconnected := goldenPlaybackClient(ctx, t, url, "phone")
			next, err := reconnected.StartCall(ctx, sid, nodesdk.CallHandler{})
			goldenMust(t, err)
			history := st.voice.Sessions()[1].Config.History
			foundResume := false
			for _, turn := range history {
				foundResume = foundResume || strings.Contains(turn.Text, resume)
				if strings.Contains(turn.Text, "XylophoneAhead") {
					t.Error("重开 Call 的提供方历史含有打断前超前生成的文本")
				}
			}
			if !foundResume {
				t.Error("重开 Call 的提供方历史没有捕获恢复后的文字输入")
			}
			goldenMust(t, next.Hangup(ctx))
			t.Logf("seed=%d 窗口=%s 本地插话=%s 消费采样=%d 命中=1", tc.seed, tc.afterDone, clk.Now().Sub(start), len(played))
		})
	}
}

func goldenPlaybackClient(ctx context.Context, t *testing.T, url, device string) *nodesdk.Client {
	return goldenPlaybackClientAuth(ctx, t, url, device, userToken)
}

func goldenPlaybackClientAuth(ctx context.Context, t *testing.T, url, device string, token nodesdk.TokenSource) *nodesdk.Client {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	client := nodesdk.NewClient(nodesdk.Config{
		URL: "ws" + strings.TrimPrefix(url, "http") + "/v2/connect", NodeID: device,
		TokenSource: token, RenderedSampleAck: true,
	})
	t.Cleanup(func() {
		cancel()
		<-done
	})
	go func() {
		defer close(done)
		_ = client.Run(ctx)
	}()
	return client
}

func goldenPlaybackNext[T any](ctx context.Context, t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case item := <-ch:
		return item
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}
