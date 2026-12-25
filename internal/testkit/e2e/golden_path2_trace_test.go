package e2e

import (
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// 只保存规约动作和断言。真实的流标识和 PCM 留在夹具内。
type goldenTrace struct {
	name       string
	generation uint64
	steps      []string
	played     []uint64
	ackSeq     uint64
}

func newGoldenTrace(name string, g uint64) goldenTrace {
	return goldenTrace{name: name, generation: g}
}

func (tr *goldenTrace) ordinal(g uint64) uint64 {
	if g == 0 {
		return 0
	}
	return g - tr.generation + 1
}

func (tr *goldenTrace) assert(claim string) {
	tr.steps = append(tr.steps, fmt.Sprintf("all { assert(%s), assert(allInvariants), stutter }", claim))
}

func (tr *goldenTrace) action(action string) {
	tr.steps = append(tr.steps, action)
	tr.assert("true")
}

func (tr *goldenTrace) media(t *testing.T, w *goldenWire, g uint64, chunks uint64, done bool) {
	t.Helper()
	var sent uint64
	tr.action("startGeneration(false)")
	for sent < chunks || done {
		m := goldenPlaybackNext(w.ctx, t, w.down)
		if a := m.GetCallEvent().GetAudio(); a != nil {
			sent++
			if a.GetGeneration() != g || a.GetChunkSeq() != sent || a.GetStartSample() != 2*(sent-1) || a.GetEndSample() != 2*sent {
				t.Fatal("实际音频无法映射到规约分片")
			}
			tr.action("generate(1)")
			tr.action("send(1)")
			tr.action(fmt.Sprintf("receive(1, %d)", sent))
		}
		if d := m.GetCallEvent().GetResponseDone(); d != nil {
			if !done || d.GetGeneration() != g || d.GetTotalChunks() != chunks || d.GetTotalSamples() != 2*chunks {
				t.Fatal("实际终帧无法映射到规约代次")
			}
			tr.action("responseDone(1)")
			done = false
		}
	}
	tr.assert(fmt.Sprintf("world.current == 1 and gen(1).generated == %d and gen(1).sent == %d", chunks, sent))
}

func (tr *goldenTrace) play(samples []goldenSample) {
	for _, sample := range samples {
		tr.played = append(tr.played, sample.position)
		g := tr.ordinal(sample.generation)
		tr.action(fmt.Sprintf("play(%d, %d)", g, sample.position))
		tr.assert(fmt.Sprintf("gen(%d).played == %s", g, goldenSet(tr.played)))
	}
}

func (tr *goldenTrace) capture(t *testing.T, stream string, a *v2.PlaybackAck) {
	t.Helper()
	tr.ackSeq++
	if a.GetStreamId() != stream || a.GetGeneration() != tr.generation || a.GetAckSeq() != tr.ackSeq {
		t.Fatalf("ACK 无法映射到规约，捕获顺序 = %d，实际序号 = %d", tr.ackSeq, a.GetAckSeq())
	}
	tr.action(fmt.Sprintf("captureAck(1, %t, %t)", a.PlayedThrough != nil, a.GetFinal()))
	i := tr.ackSeq - 1
	var missing []uint64
	for _, gap := range a.GetMissingChunks() {
		if gap.GetFromSeq() < 1 || gap.GetThroughSeq() > 3 || gap.GetFromSeq() > gap.GetThroughSeq() {
			t.Fatal("ACK 缺口无法映射到规约")
		}
		for seq := gap.GetFromSeq(); seq <= gap.GetThroughSeq(); seq++ {
			missing = append(missing, seq)
		}
	}
	tr.assert(fmt.Sprintf("gen(1).acks[%d].received == %s and gen(1).acks[%d].played == %s and gen(1).acks[%d].missing == %s",
		i, goldenWatermark(a.ReceivedThrough), i, goldenWatermark(a.PlayedThrough), i, goldenSet(missing)))
}

func (tr *goldenTrace) ack(t *testing.T, stream string, a *v2.PlaybackAck, drop bool) {
	t.Helper()
	tr.capture(t, stream, a)
	act := "deliverAck"
	if drop {
		act = "dropAck"
	}
	tr.action(fmt.Sprintf("%s(1, %d)", act, tr.ackSeq))
}

func (tr *goldenTrace) final(t *testing.T, f goldenFinal, reason string, txn int) {
	t.Helper()
	var capability string
	switch f.fact.GetPlaybackCapability() {
	case v2.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED:
		capability = "confirmed"
	case v2.PlaybackCapability_PLAYBACK_CAPABILITY_NEGOTIATED_NO_ACK:
		capability = "negotiated_no_ack"
	case v2.PlaybackCapability_PLAYBACK_CAPABILITY_UNSPECIFIED:
		capability = "unnegotiated"
	default:
		t.Fatal("未知的模型播放能力")
	}
	playback := "none"
	switch f.transcript.GetPlayback() {
	case v2.CallTranscript_PLAYBACK_CONFIRMED:
		playback = "confirmed"
	case v2.CallTranscript_PLAYBACK_UNVERIFIED:
		playback = "unverified"
	case v2.CallTranscript_PLAYBACK_UNSPECIFIED:
		if f.transcript != nil {
			t.Fatal("没有播放标记的实际助手转写")
		}
	default:
		t.Fatal("未知的模型转写标记")
	}
	var ends []uint64
	for _, segment := range f.fact.GetConfirmedSegments() {
		ends = append(ends, segment.GetEndSample())
	}
	tr.assert(fmt.Sprintf(`{
          val final = evidenceLog[evidenceLog.length() - 1]
          final.generation == %d and final.reason == %q and final.txn == %d and
            final.received == %s and final.lower == %s and final.upper == %s and final.upperUnknown == %t and
            final.capability == %q and final.playback == %q and final.segments == %s
        }`, tr.ordinal(f.fact.GetGeneration()), reason, txn,
		goldenWatermark(f.fact.ReceivedThrough), goldenWatermark(f.fact.PlayedThrough), goldenWatermark(f.fact.PossiblyPlayedThrough),
		f.fact.GetUpperUnknown(), capability, playback, goldenSet(ends)))
}

func goldenWatermark(w *uint64) string {
	if w == nil {
		return "ABSENT"
	}
	return fmt.Sprint(*w)
}

func goldenSet(values []uint64) string {
	items := make([]string, len(values))
	for i, v := range values {
		items[i] = fmt.Sprint(v)
	}
	return "Set(" + strings.Join(items, ", ") + ")"
}

func (tr goldenTrace) render(module *strings.Builder) {
	fmt.Fprintf(module, "  run %sTest = initWith(true)\n", tr.name)
	for _, step := range tr.steps {
		fmt.Fprintf(module, "    .then(%s)\n", step)
	}
}

func goldenExport(t *testing.T, normal, loss, recovery goldenTrace) {
	t.Helper()
	if recovery.name == "" {
		return // PostgreSQL 集成测试关闭时没有真实的进程恢复轨迹。
	}
	var replay strings.Builder
	const correct = "  import playback(MUTANT = \"none\").* from \"./stream_playback_window\"\n"
	replay.WriteString("module playback_trace_replay {\n" + correct)
	for _, trace := range []goldenTrace{normal, loss, recovery} {
		trace.render(&replay)
	}
	replay.WriteString("}\n\nmodule playback_trace_mutated {\n" + correct)
	loss.name = "receiveAsPlayed"
	loss.render(&replay)
	// 复用完整的实际丢 ACK 轨迹，只将最后捕获到的接收水位写入已播字段。
	replay.WriteString(`    .then({
      val i = world.log.length() - 1
      val original = world.log[i]
      val received = gen(1).acks[2].received
      world' = { ...world, log: world.log.slice(0, i).append({ ...original,
        received: received, lower: received, capability: "confirmed" }) }
    })
    .then(all { assert(ConfirmedSubsetOfPlayed), stutter })
}
`)
	data := []byte(replay.String())
	if out := os.Getenv("YANSHI_TRACE_OUT"); out != "" {
		goldenMust(t, os.WriteFile(out, data, 0o600))
	}
	const snapshot = "763c9cdfa270d4bc0328802c712feaceffeaa4f16adb2c86c54d795097eb3811"
	if got := fmt.Sprintf("%x", sha256.Sum256(data)); got != snapshot {
		t.Errorf("抽象轨迹快照变更，sha256=%s，预期 %s", got, snapshot)
	}
}
