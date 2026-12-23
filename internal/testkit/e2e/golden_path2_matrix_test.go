package e2e

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/realtime/fake"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

func TestGoldenPath2(t *testing.T) {
	t.Run("model_history", goldenPlaybackHistory)
	var normal, loss, recovery goldenTrace
	t.Run("normal_seed_40", func(t *testing.T) { normal = goldenNormal(t) })
	var delays goldenDelays
	for _, tc := range []struct {
		seed     uint64
		boundary time.Duration
		outcome  string
	}{
		{51, 299 * time.Millisecond, "proof"},
		{52, 301 * time.Millisecond, "done"},
		{53, 299 * time.Millisecond, "silent"},
		{54, 299 * time.Millisecond, "proof"},
	} {
		t.Run(fmt.Sprintf("cancel_%s_seed_%d", tc.outcome, tc.seed), func(t *testing.T) {
			trace := goldenCancel(t, tc.seed, tc.boundary, tc.outcome, &delays)
			if tc.seed == 52 {
				loss = trace
			}
		})
	}
	t.Run("vad_then_local_seed_65", func(t *testing.T) { goldenConsecutive(t, &delays) })
	t.Run("missing_seed_69", goldenMissing)
	t.Run("old_end_seed_71", goldenOldEnd)
	t.Run("legacy_seed_76", goldenLegacy)
	t.Run("same_device_seed_87", goldenSameDevice)
	t.Run("close_delete_seed_98", goldenCloseDelete)
	t.Run("gateway_crash_seed_109", func(t *testing.T) { recovery = goldenCrash(t, 109, false) })
	t.Run("gateway_crash_seed_110", func(t *testing.T) { goldenCrash(t, 110, true) })
	if t.Failed() {
		return
	}
	delays.check(t)
	goldenExport(t, normal, loss, recovery)
}

func goldenMemory() (stores, *clock.Fake) {
	clk := clock.NewFake(time.Unix(100, 0))
	st := memStores()
	st.clock, st.Stores = clk, wiring.Memory(clk)
	return st, clk
}

func goldenRead(t *testing.T, log eventlog.Log, sid string) []*v2.Event {
	t.Helper()
	events, err := eventlog.ReadAll(t.Context(), log, sid, 0)
	goldenMust(t, err)
	return events
}

type goldenFinal struct {
	fact       *v2.StreamEvidenceRecorded
	transcript *v2.CallTranscript
}

func goldenFinals(t *testing.T, log eventlog.Log, sid string) []goldenFinal {
	t.Helper()
	var finals []goldenFinal
	var closed bool
	seen := map[string]bool{}
	events := goldenRead(t, log, sid)
	for i, e := range events {
		closed = closed || e.GetSessionClosed() != nil || e.GetCallEnded() != nil
		f := e.GetStreamEvidenceRecorded()
		if f == nil || f.GetEndReason() == "" {
			continue
		}
		key := fmt.Sprintf("%s/%s/%d", f.GetStreamId(), f.GetTerminalId(), f.GetGeneration())
		if seen[key] || closed {
			t.Errorf("重复或关闭后的 FINAL %s，seq=%d", key, e.GetSeq())
		}
		seen[key] = true
		var transcript *v2.CallTranscript
		if i+1 < len(events) && events[i+1].GetCallTranscript().GetRole() == "assistant" {
			transcript = events[i+1].GetCallTranscript()
		}
		finals = append(finals, goldenFinal{f, transcript})
	}
	return finals
}

func goldenAwaitFinal(t *testing.T, log eventlog.Log, sid string, g uint64) goldenFinal {
	t.Helper()
	var f goldenFinal
	eventually(t, fmt.Sprintf("代次 %d FINAL", g), 5*time.Second, func() bool {
		for _, v := range goldenFinals(t, log, sid) {
			if v.fact.GetGeneration() == g {
				f = v
				return true
			}
		}
		return false
	})
	return f
}

func goldenAwaitDown(t *testing.T, w *goldenWire, match func(*v2.GatewayMessage) bool) *v2.GatewayMessage {
	t.Helper()
	for {
		m := goldenPlaybackNext(t, w.ctx, w.down)
		if match(m) {
			return m
		}
	}
}

func goldenNormal(t *testing.T) goldenTrace {
	const seed = 40
	st, _ := goldenMemory()
	gateway := instance(t, st, 0, true)
	ctx, player, media, _, handler := goldenScenario(t, seed)
	w := newGoldenWire(t, ctx, gateway.URL, nil)
	client := goldenPlaybackClient(t, ctx, w.srv.URL, "phone")
	sid, err := client.CreateSession(ctx, "dev", "")
	goldenMust(t, err)
	call, err := client.StartCall(ctx, sid, handler)
	goldenMust(t, err)
	script, samples := goldenReply(seed, 1, 3, true)
	st.voice.Sessions()[0].Emit(script...)
	done := goldenWaitEvent(t, ctx, media, func(e *v2.CallEvent) bool { return e.GetResponseDone() != nil }).GetResponseDone()
	g := done.GetGeneration()
	trace := newGoldenTrace("normal", g)
	trace.media(t, w, g, 3, true)
	first := goldenPlaybackNext(t, ctx, w.acks)
	trace.ack(t, call.StreamID(), first, false)
	w.ack(first)
	consumed := player.consume(t, 6)
	for i, sample := range consumed {
		if sample.value != samples[i] || sample.generation != g {
			t.Fatalf("消费样本标识与提供方不同，位置 %d", i)
		}
	}
	trace.play(consumed)
	goldenReport(t, call, player, g)
	if !call.PlaybackDrained(g) {
		t.Fatal("宿主排空后 SDK 未发出终态报告")
	}
	a := goldenPlaybackNext(t, ctx, w.acks)
	if !a.GetFinal() || a.GetPlayedThrough() != 6 {
		t.Fatalf("完整播放 ACK = %v", a)
	}
	trace.ack(t, call.StreamID(), a, false)
	w.ack(a)
	f := goldenAwaitFinal(t, st.Log, sid, g)
	player.check(t, f.fact)
	if f.fact.GetEndReason() != "response_done" || f.fact.GetPlayedThrough() != 6 ||
		f.transcript.GetPlayback() != v2.CallTranscript_PLAYBACK_CONFIRMED {
		t.Fatal("完整播放未形成确认转写")
	}
	trace.final(t, f, "terminal_final", 1)
	goldenMust(t, call.Hangup(ctx))
	goldenWaitEvent(t, ctx, media, isEnded("hangup"))
	return trace
}

type goldenDelays struct {
	device, gateway, remote []time.Duration
	unknown                 int
}

func (d *goldenDelays) check(t *testing.T) {
	t.Helper()
	for _, stage := range []struct {
		name string
		all  []time.Duration
		want int
	}{
		{"端停播", d.device, 6}, {"网关封代", d.gateway, 6}, {"远端终止", d.remote, 3},
	} {
		if len(stage.all) != stage.want {
			t.Fatalf("%s 样本数 = %d，预期 %d", stage.name, len(stage.all), stage.want)
		}
		slices.Sort(stage.all)
		at := func(percent int) time.Duration { return stage.all[(percent*len(stage.all)+99)/100-1] }
		t.Logf("虚拟 %s N=%d p50=%s p95=%s p99=%s", stage.name, len(stage.all), at(50), at(95), at(99))
	}
	if d.unknown != 2 {
		t.Fatalf("termination_unknown = %d，预期 2", d.unknown)
	}
	t.Logf("termination_unknown=%d", d.unknown)
}

func goldenHistogram(t *testing.T, h *prometheus.HistogramVec) uint64 {
	t.Helper()
	m := &dto.Metric{}
	goldenMust(t, h.WithLabelValues("call").(prometheus.Metric).Write(m))
	return m.GetHistogram().GetSampleCount()
}

func goldenUnknown(t *testing.T) int {
	t.Helper()
	m := &dto.Metric{}
	goldenMust(t, metrics.StreamTerminationUnknown.WithLabelValues("call").Write(m))
	return int(m.GetCounter().GetValue())
}

func goldenCancel(t *testing.T, seed uint64, boundary time.Duration, outcome string, timings *goldenDelays) goldenTrace {
	st, clk := goldenMemory()
	requested := make(chan time.Time, 2)
	st.voice.Script = &fake.Script{Cancel: func() []realtime.Event { requested <- clk.Now(); return nil }}
	gateway := instance(t, st, 0, true)
	ctx, player, media, cancels, handler := goldenScenario(t, seed)
	stop := handler.OnCancelled
	handler.OnCancelled = func(c *nodesdk.Call, msg *v2.StreamCancelled) {
		clk.Advance(time.Duration(seed%4+1) * time.Millisecond)
		stop(c, msg)
	}
	w := newGoldenWire(t, ctx, gateway.URL, nil)
	client := goldenPlaybackClient(t, ctx, w.srv.URL, "phone")
	sid, err := client.CreateSession(ctx, "dev", "")
	goldenMust(t, err)
	call, err := client.StartCall(ctx, sid, handler)
	goldenMust(t, err)
	voice := st.voice.Sessions()[0]
	begin := clk.Now()
	script, _ := goldenReply(seed, 1, 3, false)
	voice.Emit(script...)
	last := goldenWaitEvent(t, ctx, media, func(e *v2.CallEvent) bool { return e.GetAudio().GetChunkSeq() == 3 }).GetAudio()
	g := last.GetGeneration()
	trace := newGoldenTrace("lossInterrupt", g)
	trace.media(t, w, g, 3, false)
	first := goldenPlaybackNext(t, ctx, w.acks)
	trace.ack(t, call.StreamID(), first, true)
	trace.play(player.consume(t, 1))
	goldenReport(t, call, player, g)
	second := goldenPlaybackNext(t, ctx, w.acks)
	if second.GetPlayedThrough() != 1 {
		t.Fatalf("丢失的进度 ACK = %v", second)
	}
	trace.ack(t, call.StreamID(), second, true)

	clk.Advance(5*time.Second - clk.Now().Sub(begin))
	spoken := clk.Now()
	unknownStart := goldenUnknown(t)
	remoteStart := goldenHistogram(t, metrics.StreamCancelRemote)
	gatewayStart := goldenHistogram(t, metrics.StreamCancelGateway)
	deviceStart := goldenHistogram(t, metrics.StreamCancelDevice)
	goldenMust(t, call.Interrupt(ctx))
	local := goldenPlaybackNext(t, ctx, cancels)
	timings.device = append(timings.device, clk.Now().Sub(spoken))
	trace.action(fmt.Sprintf("cancel(%d)", trace.ordinal(local.GetGeneration())))
	control := goldenPlaybackNext(t, ctx, w.controls)
	if local.GetCancelId() != control.GetCancelId() || local.GetGeneration() != g || local.GetStreamId() != call.StreamID() {
		t.Fatal("本地取消没有绑定到实际上行目标")
	}
	// 在读写口的可观察边界推进虚拟时钟，生产计量另行核对样本数。
	relay := clk.Now()
	clk.Advance(time.Duration(seed%5+2) * time.Millisecond)
	w.interrupt(control)
	msg := goldenAwaitDown(t, w, func(m *v2.GatewayMessage) bool { return m.GetStreamCancelled() != nil }).GetStreamCancelled()
	sealed := clk.Now()
	if msg.GetCancelId() != local.GetCancelId() || msg.GetGeneration() != g {
		t.Fatal("网关取消回执没有绑定到本地取消")
	}
	timings.gateway = append(timings.gateway, sealed.Sub(relay))
	remote := goldenPlaybackNext(t, ctx, requested)
	if outcome != "silent" {
		clk.Advance(time.Duration(seed%7+6) * time.Millisecond)
		kind := realtime.ResponseDone
		if outcome == "proof" {
			kind = realtime.ResponseCancelled
		}
		voice.Emit(realtime.Event{Kind: kind, ResponseID: "reply-1"})
		if outcome == "proof" {
			eventually(t, "远端终止被计量", 3*time.Second, func() bool {
				return goldenHistogram(t, metrics.StreamCancelRemote) == remoteStart+1
			})
			timings.remote = append(timings.remote, clk.Now().Sub(remote))
		}
	}
	if !call.PlaybackStopped(g) {
		t.Fatal("宿主停播报告未被 SDK 接受")
	}
	a := goldenPlaybackNext(t, ctx, w.acks)
	if a.GetCancelId() != local.GetCancelId() || a.GetPlayedThrough() != 1 || a.StopElapsedUs == nil || a.GetFinal() {
		t.Fatalf("停播 ACK = %v", a)
	}
	trace.capture(t, call.StreamID(), a)
	clk.Advance(sealed.Add(boundary).Sub(clk.Now()))
	late := boundary > 300*time.Millisecond
	if late {
		trace.action("expireWindow(1)")
	}
	w.ack(a)
	trace.action("deliverAck(1, 3)")
	goldenMust(t, call.Mute(ctx, true))
	eventually(t, "播放 ACK 之后的上行栅栏", 3*time.Second, func() bool {
		_, _, _, _, muted := voice.Snapshot()
		return muted
	})
	wantLower, wantDevice := uint64(1), uint64(1)
	if late {
		wantLower, wantDevice = 0, 0
	} else {
		clk.Advance(2 * time.Millisecond)
		trace.action("expireWindow(1)")
	}
	trace.action("finalizeExpired(1)")
	f := goldenAwaitFinal(t, st.Log, sid, g)
	player.check(t, f.fact)
	if f.fact.GetEndReason() != "interrupted" || f.fact.GetPlayedThrough() != wantLower || (f.fact.PlayedThrough == nil) != late ||
		f.fact.GetPossiblyPlayedThrough() != 6 || f.transcript != nil || len(f.fact.GetConfirmedSegments()) != 0 {
		t.Fatalf("%s 窗口边界证据 = %v，正文存在 = %t", boundary, f.fact, f.transcript != nil)
	}
	trace.final(t, f, "window_expired", 1)
	goldenMust(t, call.Hangup(ctx))
	goldenWaitEvent(t, ctx, media, isEnded("hangup"))
	wantRemote, wantUnknown := uint64(0), 1
	if outcome == "proof" {
		wantRemote, wantUnknown = 1, 0
	}
	unknown := goldenUnknown(t) - unknownStart
	if unknown != wantUnknown || goldenHistogram(t, metrics.StreamCancelRemote)-remoteStart != wantRemote ||
		goldenHistogram(t, metrics.StreamCancelGateway)-gatewayStart != 1 || goldenHistogram(t, metrics.StreamCancelDevice)-deviceStart != wantDevice {
		t.Fatalf("取消计量不匹配，模式 %s 确认远端=%d 未知=%d", outcome, wantRemote, unknown)
	}
	timings.unknown += unknown
	t.Logf("seed=%d 丢 ACK=2 延迟 ACK=1 窗口=%s 提供方 %s=1 unknown=%d", seed, boundary, outcome, unknown)
	return trace
}

func goldenConsecutive(t *testing.T, timings *goldenDelays) {
	const seed = 65
	st, clk := goldenMemory()
	st.voice.Script = &fake.Script{Reply: func(string) []realtime.Event { return nil }}
	gateway := instance(t, st, 0, true)
	ctx, player, media, cancels, handler := goldenScenario(t, seed)
	stop := handler.OnCancelled
	handler.OnCancelled = func(c *nodesdk.Call, msg *v2.StreamCancelled) {
		clk.Advance(3 * time.Millisecond)
		stop(c, msg)
	}
	w := newGoldenWire(t, ctx, gateway.URL, func(m *v2.GatewayMessage) bool {
		e := m.GetCallEvent()
		return m.GetStreamCancelled() != nil ||
			e.GetAudio().GetResponseId() == "reply-1" && e.GetAudio().GetChunkSeq() != 2 ||
			e.GetResponseDone().GetResponseId() == "reply-1"
	})
	client := goldenPlaybackClient(t, ctx, w.srv.URL, "phone")
	sid, err := client.CreateSession(ctx, "dev", "")
	goldenMust(t, err)
	call, err := client.StartCall(ctx, sid, handler)
	goldenMust(t, err)
	voice := st.voice.Sessions()[0]
	script, _ := goldenReply(seed, 1, 3, true)
	voice.Emit(script...)
	chunk := func(seq uint64) *v2.GatewayMessage {
		return goldenAwaitDown(t, w, func(m *v2.GatewayMessage) bool { return m.GetCallEvent().GetAudio().GetChunkSeq() == seq })
	}
	first, second, staleAudio := chunk(1), chunk(2), chunk(3)
	oldDone := goldenAwaitDown(t, w, func(m *v2.GatewayMessage) bool { return m.GetCallEvent().GetResponseDone() != nil })
	w.write(1, first)
	w.write(1, second)
	goldenWaitEvent(t, ctx, media, func(e *v2.CallEvent) bool { return e.GetAudio().GetChunkSeq() == 2 })
	g := first.GetCallEvent().GetAudio().GetGeneration()
	oldAck := goldenPlaybackNext(t, ctx, w.acks)
	player.consume(t, 1)
	goldenReport(t, call, player, g)
	newAck := goldenPlaybackNext(t, ctx, w.acks)
	w.ack(newAck)
	w.ack(oldAck)
	w.ack(newAck)
	unknown := goldenUnknown(t)
	remote := goldenHistogram(t, metrics.StreamCancelRemote)
	gatewayCount := goldenHistogram(t, metrics.StreamCancelGateway)
	clk.Advance(5 * time.Second)
	vad := clk.Now()
	goldenMust(t, call.SendAudio(ctx, fake.Utterance("由模型检测的插话")))
	vadFrame := goldenAwaitDown(t, w, func(m *v2.GatewayMessage) bool { return m.GetStreamCancelled() != nil })
	clk.Advance(4 * time.Millisecond)
	sealed := clk.Now()
	timings.gateway = append(timings.gateway, sealed.Sub(vad))
	w.write(1, vadFrame)
	if note := goldenPlaybackNext(t, ctx, cancels); note.GetGeneration() != g || note.GetReason() != "speech_started" {
		t.Fatal("提供方 VAD 没有单独触发第一次打断")
	}
	timings.device = append(timings.device, clk.Now().Sub(sealed))
	if !call.PlaybackStopped(g) {
		t.Fatal("SDK 没有记录 VAD 停播")
	}
	w.ack(goldenPlaybackNext(t, ctx, w.acks))

	script, _ = goldenReply(seed, 2, 1, false)
	voice.Emit(script...)
	secondAudio := goldenWaitEvent(t, ctx, media, func(e *v2.CallEvent) bool { return e.GetAudio().GetResponseId() == "reply-2" }).GetAudio()
	if secondAudio.GetGeneration() != g+1 {
		t.Fatal("第一次打断后未开启新代")
	}
	w.write(1, staleAudio)
	w.write(1, oldDone)
	// 同一条 WS 的下一帧已送到宿主后，迟到帧才算真正经过 SDK。
	const barrier = "第二代在迟到旧帧后继续"
	voice.Emit(
		realtime.Event{Kind: realtime.AssistantAudio, ResponseID: "reply-1", Audio: []byte{1, 2, 3, 4}},
		realtime.Event{Kind: realtime.ResponseDone, ResponseID: "reply-1"},
		realtime.Event{Kind: realtime.AssistantText, ResponseID: "reply-2", Text: barrier},
	)
	goldenAwaitDown(t, w, func(m *v2.GatewayMessage) bool {
		e := m.GetCallEvent()
		if e.GetAudio().GetResponseId() == "reply-1" || e.GetResponseDone().GetResponseId() == "reply-1" {
			t.Error("封代后仍从网关发出了提供商的旧帧")
		}
		return e.GetText().GetText() == barrier
	})
	goldenWaitEvent(t, ctx, media, func(e *v2.CallEvent) bool {
		if e.GetAudio().GetResponseId() == "reply-1" || e.GetResponseDone().GetResponseId() == "reply-1" {
			t.Error("换代后旧音频或终帧仍然进入宿主")
		}
		return e.GetText().GetText() == barrier
	})
	if got := player.consume(t, 1)[0].generation; got != secondAudio.GetGeneration() {
		t.Fatalf("新代次开始后实际消费旧代 %d", got)
	}
	goldenReport(t, call, player, secondAudio.GetGeneration())
	spoken := clk.Now()
	goldenMust(t, call.Interrupt(ctx))
	local := goldenPlaybackNext(t, ctx, cancels)
	timings.device = append(timings.device, clk.Now().Sub(spoken))
	ctl := goldenPlaybackNext(t, ctx, w.controls)
	relay := clk.Now()
	clk.Advance(5 * time.Millisecond)
	w.interrupt(ctl)
	cancelFrame := goldenAwaitDown(t, w, func(m *v2.GatewayMessage) bool { return m.GetStreamCancelled().GetCancelId() == local.GetCancelId() })
	remoteStart := clk.Now()
	timings.gateway = append(timings.gateway, remoteStart.Sub(relay))
	w.write(1, cancelFrame)
	if !call.PlaybackStopped(local.GetGeneration()) {
		t.Fatal("第二次打断后 SDK 没有记录停播")
	}
	clk.Advance(9 * time.Millisecond)
	voice.Emit(realtime.Event{Kind: realtime.ResponseCancelled, ResponseID: "reply-2"})
	eventually(t, "第二次打断的远端终止", 3*time.Second, func() bool {
		return goldenHistogram(t, metrics.StreamCancelRemote) == remote+1
	})
	timings.remote = append(timings.remote, clk.Now().Sub(remoteStart))
	if goldenUnknown(t) != unknown || goldenHistogram(t, metrics.StreamCancelGateway) != gatewayCount+2 {
		t.Fatal("连续打断的取消计数错误")
	}
	// 先收到新代的终帧，确保迟到旧终帧没有封住该代。
	script, _ = goldenReply(seed, 3, 3, true)
	voice.Emit(script...)
	third := goldenWaitEvent(t, ctx, media, func(e *v2.CallEvent) bool {
		if e.GetResponseDone().GetResponseId() == "reply-1" || e.GetAudio().GetResponseId() == "reply-1" {
			t.Error("旧代迟到的媒体帧进入了宿主")
		}
		return e.GetResponseDone().GetResponseId() == "reply-3"
	}).GetResponseDone()
	player.consume(t, 6)
	goldenReport(t, call, player, third.GetGeneration())
	if !call.PlaybackDrained(third.GetGeneration()) {
		t.Fatal("迟到旧终帧封住了新代次")
	}
	for {
		a := goldenPlaybackNext(t, ctx, w.acks)
		w.ack(a)
		if a.GetGeneration() == third.GetGeneration() && a.GetFinal() {
			break
		}
	}
	clk.Advance(301 * time.Millisecond)
	for _, generation := range []uint64{g, secondAudio.GetGeneration(), third.GetGeneration()} {
		f := goldenAwaitFinal(t, st.Log, sid, generation)
		player.check(t, f.fact)
		if generation != third.GetGeneration() && (f.transcript != nil || len(f.fact.GetConfirmedSegments()) != 0) {
			t.Fatal("被打断的代次写入了无对齐文本")
		}
	}
	goldenMust(t, call.Hangup(ctx))
	goldenWaitEvent(t, ctx, media, isEnded("hangup"))
	t.Log("seed=65 VAD=1 连续打断=2 乱序 ACK=1 重复 ACK=1 乱序音频=1 重复音频=1 迟到音频=1 迟到 ResponseDone=1 网关过滤迟到提供方帧=2")
}

func goldenMissing(t *testing.T) {
	const seed = 69
	st, _ := goldenMemory()
	gateway := instance(t, st, 0, true)
	ctx, player, media, _, handler := goldenScenario(t, seed)
	w := newGoldenWire(t, ctx, gateway.URL, func(m *v2.GatewayMessage) bool {
		return m.GetCallEvent().GetAudio().GetChunkSeq() == 2
	})
	client := goldenPlaybackClient(t, ctx, w.srv.URL, "phone")
	sid, err := client.CreateSession(ctx, "dev", "")
	goldenMust(t, err)
	call, err := client.StartCall(ctx, sid, handler)
	goldenMust(t, err)
	script, samples := goldenReply(seed, 1, 3, true)
	st.voice.Sessions()[0].Emit(script...)
	dropped := goldenAwaitDown(t, w, func(m *v2.GatewayMessage) bool { return m.GetCallEvent().GetAudio().GetChunkSeq() == 2 })
	g := goldenWaitEvent(t, ctx, media, func(e *v2.CallEvent) bool { return e.GetResponseDone() != nil }).GetResponseDone().GetGeneration()
	if dropped.GetCallEvent().GetAudio().GetGeneration() != g {
		t.Fatal("丢片没有命中目标代次")
	}
	played := player.consume(t, 4)
	for i, position := range []uint64{0, 1, 4, 5} {
		if played[i].position != position || played[i].value != samples[position] {
			t.Fatal("播放器没有跨缺口消费正确的采样")
		}
	}
	goldenReport(t, call, player, g)
	if !call.PlaybackDrained(g) {
		t.Fatal("带缺片的播放没有排空")
	}
	for {
		a := goldenPlaybackNext(t, ctx, w.acks)
		w.ack(a)
		if a.GetFinal() {
			break
		}
	}
	f := goldenAwaitFinal(t, st.Log, sid, g)
	player.check(t, f.fact)
	missing := f.fact.GetMissingChunks()
	if f.fact.GetPlayedThrough() != 2 || f.fact.GetPossiblyPlayedThrough() != 6 || len(missing) != 1 ||
		missing[0].GetFromSeq() != 2 || missing[0].GetThroughSeq() != 2 || f.transcript != nil {
		t.Fatalf("缺片的 FINAL = %v", f.fact)
	}
	goldenMust(t, call.Hangup(ctx))
	goldenWaitEvent(t, ctx, media, isEnded("hangup"))
	t.Log("seed=69 缺片=1 跨缺口消费=2")
}

func goldenLegacy(t *testing.T) {
	const seed = 76
	st, clk := goldenMemory()
	e := &env{t: t, srv: instance(t, st, 0, true)}
	phone := e.dialCall("phone")
	sid := phone.createSession()
	phone.start(sid, "legacy")
	ready := phone.waitFor("旧端 CallReady", func(e *v2.CallEvent) bool { return e.GetReady() != nil }).GetReady()
	voice := st.voice.Sessions()[0]
	script, _ := goldenReply(seed, 1, 3, true)
	voice.Emit(script...)
	a := phone.waitFor("旧端音频", func(e *v2.CallEvent) bool { return e.GetAudio() != nil }).GetAudio()
	d := phone.waitFor("旧端终帧", func(e *v2.CallEvent) bool { return e.GetResponseDone() != nil }).GetResponseDone()
	if ready.GetEffectiveFeatures() != nil || ready.GetStreamId() != "" || a.GetGeneration() != 0 ||
		a.GetChunkSeq() != 0 || d.GetGeneration() != 0 || d.GetTotalSamples() != 0 {
		t.Fatal("未协商的连接收到新形状")
	}
	player := newGoldenPlayer()
	legacyAudio := proto.CloneOf(a)
	// 旧协议用第一条回复的到达顺序推导出首片位置。
	legacyAudio.Generation = 1
	player.enqueue(&v2.CallEvent{Kind: &v2.CallEvent_Audio{Audio: legacyAudio}})
	player.consume(t, 1)
	phone.control("legacy", v2.CallAction_CALL_ACTION_INTERRUPT)
	phone.waitFor("旧端降级停播", func(e *v2.CallEvent) bool { return e.GetSpeech() != nil })
	clk.Advance(301 * time.Millisecond)
	f := goldenAwaitFinal(t, st.Log, sid, 1)
	player.check(t, f.fact)
	if f.fact.PlayedThrough != nil || f.fact.GetPlaybackCapability() != v2.PlaybackCapability_PLAYBACK_CAPABILITY_UNSPECIFIED ||
		f.fact.GetPossiblyPlayedThrough() != 6 || f.transcript != nil {
		t.Fatalf("旧端证据 = %v", f.fact)
	}
	phone.control("legacy", v2.CallAction_CALL_ACTION_HANGUP)
	phone.waitFor("旧端挂断", isEnded("hangup"))
	t.Log("seed=76 未协商=1 降级停播=1")
}

func goldenSameDevice(t *testing.T) {
	const seed = 87
	st, _ := goldenMemory()
	e := &env{t: t, srv: instance(t, st, 0, true)}
	features := &v2.StreamFeatures{Version: 1, ReceivedAck: true, RenderedSampleAck: true}
	type connected struct {
		phone       *callClient
		sid, stream string
		player      *goldenPlayer
	}
	start := func() connected {
		phone := e.dialCall("same-device", features)
		sid := phone.createSession()
		phone.send(&v2.NodeMessage{Msg: &v2.NodeMessage_CallStart{CallStart: &v2.CallStart{
			SessionId: sid, CallId: "same-call-id", PlayerFeatures: features,
		}}})
		ready := phone.waitFor("同一设备的 CallReady", func(e *v2.CallEvent) bool { return e.GetReady() != nil }).GetReady()
		return connected{phone, sid, ready.GetStreamId(), newGoldenPlayer()}
	}
	first, second := start(), start()
	if first.stream == "" || second.stream == "" || first.stream == second.stream {
		t.Fatal("两个连接没有独立的通话流")
	}
	for i, session := range st.voice.Sessions() {
		script, _ := goldenReply(seed, uint64(i+1), 3, true)
		session.Emit(script...)
	}
	ready := func(c connected) *v2.PlaybackAck {
		done := c.phone.waitFor("双连接终帧", func(e *v2.CallEvent) bool { return e.GetResponseDone() != nil }).GetResponseDone()
		c.phone.mu.Lock()
		for _, e := range c.phone.events {
			c.player.enqueue(e)
		}
		c.phone.mu.Unlock()
		c.player.consume(t, int(done.GetTotalSamples()))
		return &v2.PlaybackAck{StreamId: c.stream, Generation: done.GetGeneration(), AckSeq: 1,
			ReceivedThrough: proto.Uint64(done.GetTotalSamples()), PlayedThrough: proto.Uint64(c.player.prefix(done.GetGeneration())), Final: true}
	}
	send := func(c connected, ack *v2.PlaybackAck) {
		c.phone.send(&v2.NodeMessage{Msg: &v2.NodeMessage_PlaybackAck{PlaybackAck: ack}})
	}
	firstAck, secondAck := ready(first), ready(second)
	wrong := proto.CloneOf(firstAck)
	wrong.PlayedThrough, wrong.AckSeq, wrong.Final = proto.Uint64(0), 99, false
	send(second, wrong)
	send(second, secondAck)
	send(first, firstAck)
	for _, c := range []connected{first, second} {
		f := goldenAwaitFinal(t, st.Log, c.sid, 1)
		c.player.check(t, f.fact)
		if f.fact.GetStreamId() != c.stream || f.fact.GetTerminalId() != "same-device" || f.fact.GetPlayedThrough() != 6 ||
			f.transcript.GetPlayback() != v2.CallTranscript_PLAYBACK_CONFIRMED {
			t.Fatalf("连接间的 ACK 干扰了证据 %v", f.fact)
		}
		c.phone.control("same-call-id", v2.CallAction_CALL_ACTION_HANGUP)
		c.phone.waitFor("双连接挂断", isEnded("hangup"))
	}
	t.Log("seed=87 同设备双连接=1 错连接 ACK=1")
}

func goldenCloseDelete(t *testing.T) {
	const seed = 98
	for _, race := range []bool{false, true} {
		t.Run(fmt.Sprint(race), func(t *testing.T) {
			st, clk := goldenMemory()
			core := wiring.New(st.Stores, wiring.Options{Clock: clk})
			gateway := instance(t, st, 0, true)
			ctx, _, media, _, handler := goldenScenario(t, seed)
			client := goldenPlaybackClient(t, ctx, gateway.URL, "phone")
			sid, err := client.CreateSession(ctx, "dev", "")
			goldenMust(t, err)
			call, err := client.StartCall(ctx, sid, handler)
			goldenMust(t, err)
			voice := st.voice.Sessions()[0]
			script, _ := goldenReply(seed, 1, 3, false)
			voice.Emit(script...)
			g := goldenWaitEvent(t, ctx, media, func(e *v2.CallEvent) bool { return e.GetAudio().GetChunkSeq() == 3 }).GetAudio().GetGeneration()
			late := &v2.StreamEvidenceRecorded{StreamId: call.StreamID(), TerminalId: "phone", Generation: g,
				EvidenceVersion: 1, SampleRateHz: realtime.OutputSampleRate, EndReason: "interrupted"}
			deleteSession := func() error { return core.Service.Delete(ctx, sid, "end_user", "") }
			closeSession := func() error { return core.Service.Close(ctx, sid, "user", "") }
			if race {
				gate := make(chan struct{})
				closed, deleted := make(chan error, 1), make(chan error, 1)
				go func() { <-gate; closed <- closeSession() }()
				go func() { <-gate; deleted <- deleteSession() }()
				close(gate)
				goldenMust(t, goldenPlaybackNext(t, ctx, deleted))
				if err := goldenPlaybackNext(t, ctx, closed); err != nil && !errors.Is(err, service.ErrNotFound) {
					t.Fatal(err)
				}
			} else {
				goldenMust(t, closeSession())
				before := goldenRead(t, st.Log, sid)
				if !errors.Is(core.Service.RecordCallFinal(ctx, sid, late, service.CallFinalTranscript{}), service.ErrConflict) {
					t.Fatal("关闭后接受了迟到 FINAL")
				}
				if after := goldenRead(t, st.Log, sid); len(after) != len(before) || after[len(after)-1].GetSessionClosed() == nil {
					t.Fatal("关闭后日志仍有追加")
				}
				goldenMust(t, deleteSession())
			}
			goldenFinals(t, st.Log, sid)
			jan := core.Janitor("golden", nil, nil, 0)
			for {
				worked, err := jan.Step(ctx)
				goldenMust(t, err)
				if !worked {
					break
				}
			}
			if !errors.Is(core.Service.RecordCallFinal(ctx, sid, late, service.CallFinalTranscript{}), service.ErrNotFound) {
				t.Fatal("删除后接受了迟到 FINAL")
			}
			if renewed, err := core.Service.RenewCall(ctx, sid, call.StreamID()); err != nil || renewed {
				t.Fatalf("通话租约删除后复活：%t %v", renewed, err)
			}
			if n := len(goldenRead(t, st.Log, sid)); n != 0 {
				t.Fatalf("删除后还存在 %d 个持久事件", n)
			}
			t.Logf("seed=%d 关闭删除并发=%t 删除后拒旧=1", seed, race)
		})
	}
}

type goldenDraft struct {
	deltas  chan *v2.LiveDelta
	initial chan struct{}
}

func (d goldenDraft) OnEvent(e *v2.Event) {
	if e.GetSessionCreated() != nil {
		close(d.initial)
	}
}
func (d goldenDraft) OnDelta(delta *v2.LiveDelta) { d.deltas <- delta }
func (d goldenDraft) OnEnded(string)              {}

func goldenOldEnd(t *testing.T) {
	const seed = 71
	st, _ := goldenMemory()
	var bus live.Bus
	st.onLiveBus = func(b live.Bus) { bus = b }
	gateway := instance(t, st, 0, true)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	w := newGoldenWire(t, ctx, gateway.URL, func(m *v2.GatewayMessage) bool { return m.GetDelta().GetEnd() })
	client := goldenPlaybackClient(t, ctx, w.srv.URL, "phone")
	sid, err := client.CreateSession(ctx, "dev", "")
	goldenMust(t, err)
	draft := goldenDraft{make(chan *v2.LiveDelta, 8), make(chan struct{})}
	defer client.Subscribe(sid, 0, draft)()
	goldenPlaybackNext(t, ctx, draft.initial)
	old := live.Delta{SessionID: sid, RunID: "draft", StreamID: "draft", Attempt: 1, Generation: 1, ChunkSeq: 1, Text: "旧代"}
	bus.Publish(old)
	goldenPlaybackNext(t, ctx, draft.deltas)
	old.Text, old.End = "", true
	bus.Publish(old)
	end := goldenAwaitDown(t, w, func(m *v2.GatewayMessage) bool { return m.GetDelta().GetEnd() })
	next := old
	next.Generation, next.Text, next.End = 2, "新代", false
	bus.Publish(next)
	if got := goldenPlaybackNext(t, ctx, draft.deltas); got.GetGeneration() != next.Generation {
		t.Fatalf("新代草稿未生效，代次 = %d", got.GetGeneration())
	}
	w.write(1, end)
	next.ChunkSeq, next.Text = 2, "仍可追加"
	bus.Publish(next)
	if got := goldenPlaybackNext(t, ctx, draft.deltas); got.GetEnd() || got.GetGeneration() != next.Generation || got.GetChunkSeq() != next.ChunkSeq {
		t.Fatalf("迟到 End 改变了新代草稿，代次 = %d，片号 = %d", got.GetGeneration(), got.GetChunkSeq())
	}
	t.Logf("seed=%d 迟到 End=1", seed)
}
