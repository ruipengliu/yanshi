package call

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

func evidenceFixture() (*Call, *response, *clock.Fake) {
	clk := clock.NewFake(time.Unix(100, 0))
	r := &response{generation: 1, samples: 10, sentChunks: 2, playback: playbackWindow{firstSent: clk.Now()}}
	r.playback.sentAudio(&v2.CallOutputAudio{ChunkSeq: 1, EndSample: 4})
	r.playback.sentAudio(&v2.CallOutputAudio{ChunkSeq: 2, StartSample: 4, EndSample: 10})
	c := &Call{m: &Manager{Service: &service.Service{Store: &session.Store{Clock: clk}}},
		terminalID: "terminal", meterID: "stream", evidence: []*response{r},
		features: &v2.StreamFeatures{Version: 1, ReceivedAck: true, RenderedSampleAck: true}}
	return c, r, clk
}

func playbackAck(seq, received, played uint64) *v2.PlaybackAck {
	return &v2.PlaybackAck{StreamId: "stream", Generation: 1, AckSeq: seq,
		ReceivedThrough: proto.Uint64(received), PlayedThrough: proto.Uint64(played)}
}

func TestPlaybackWindowBoundaryAndValidation(t *testing.T) {
	c, r, clk := evidenceFixture()
	c.sealEvidenceLocked(r, "interrupted", "cancel")
	if c.PlaybackAck("other", playbackAck(1, 4, 4)) || c.PlaybackAck("terminal", playbackAck(1, 11, 4)) ||
		c.PlaybackAck("terminal", playbackAck(1, 4, 5)) {
		t.Fatal("接受了其他终端、越界或缺少接收证据的回报")
	}
	if !c.PlaybackAck("terminal", playbackAck(1, 4, 2)) ||
		c.PlaybackAck("terminal", playbackAck(1, 6, 5)) ||
		c.PlaybackAck("terminal", playbackAck(2, 3, 2)) ||
		c.PlaybackAck("terminal", playbackAck(2, 6, 1)) {
		t.Fatal("回报序号或水位的单调性错误")
	}
	clk.Advance(299 * time.Millisecond)
	if !c.PlaybackAck("terminal", playbackAck(2, 10, 6)) {
		t.Fatal("窗口内迟到的回报未推进确认水位")
	}
	clk.Advance(2 * time.Millisecond)
	if c.PlaybackAck("terminal", playbackAck(3, 10, 8)) || c.finalEvidence(r).GetPlayedThrough() != 6 {
		t.Fatal("已经到期的证据被修改")
	}
}

func TestPlaybackFinalAndDisconnect(t *testing.T) {
	c, r, _ := evidenceFixture()
	c.sealEvidenceLocked(r, "interrupted", "cancel")
	ack := playbackAck(1, 4, 3)
	ack.Final, ack.CancelId = true, "other"
	ack.MissingChunks = []*v2.StreamSequenceRange{{FromSeq: 2, ThroughSeq: 2}}
	if !c.PlaybackAck("terminal", ack) || r.playback.ready {
		t.Fatal("取消标识未匹配时不应提前结清")
	}
	ack.AckSeq, ack.CancelId, ack.StopElapsedUs = 2, "cancel", proto.Uint64(123)
	if !c.PlaybackAck("terminal", ack) || !r.playback.ready || !r.playback.stopSeen ||
		c.PlaybackAck("terminal", playbackAck(3, 10, 8)) || c.finalEvidence(r).GetPossiblyPlayedThrough() != 10 {
		t.Fatal("最终 ACK 未提前关窗或不当地收窄跨洞上界")
	}
	c, r, _ = evidenceFixture()
	if !c.PlaybackAck("terminal", playbackAck(1, 10, 6)) {
		t.Fatal("未收到断线前的回报")
	}
	c.sealEvidenceLocked(r, "response_done", "")
	c.sealEvidenceLocked(r, service.CallEndDisconnected, "")
	if f := c.finalEvidence(r); f.GetPossiblyPlayedThrough() != 10 || f.GetUpperUnknown() ||
		f.GetPlayedThrough() != 6 || f.GetPlaybackCapability() != v2.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED ||
		f.GetEndReason() != service.CallEndDisconnected {
		t.Fatalf("断线证据 = %v", f)
	}
}

func TestCompletedPlaybackWindowDeadline(t *testing.T) {
	for _, tc := range []struct {
		name  string
		done  time.Duration
		grace time.Duration
		want  time.Duration
	}{
		{name: "预计播完较晚", done: 100 * time.Millisecond, want: 2300 * time.Millisecond},
		{name: "生成结束较晚", done: 3 * time.Second, want: 3300 * time.Millisecond},
		{name: "自定义宽限", done: 100 * time.Millisecond, grace: 200 * time.Millisecond, want: 1500 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, r, clk := evidenceFixture()
			c.m.PlaybackGrace = tc.grace
			r.samples = realtime.OutputSampleRate
			clk.Advance(tc.done)
			c.sealEvidenceLocked(r, "response_done", "")
			if got := r.playback.deadline.Sub(r.playback.firstSent); got != tc.want {
				t.Fatalf("窗口结束 = %s，预期 %s", got, tc.want)
			}
			clk.Advance(time.Millisecond)
			c.sealEvidenceLocked(r, "interrupted", "cancel")
			if got := r.playback.deadline.Sub(clk.Now()); got != 300*time.Millisecond {
				t.Fatalf("打断窗口 = %s，预期 300ms", got)
			}
		})
	}
}
