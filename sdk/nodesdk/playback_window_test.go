package nodesdk

import (
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func windowAudio(seq uint64, samples int) *v1.CallOutputAudio {
	return &v1.CallOutputAudio{Generation: 1, ChunkSeq: seq, StartSample: (seq - 1) * uint64(samples), EndSample: seq * uint64(samples), Pcm: make([]byte, samples*2)}
}

// 只有第 2 片迟到。短抖动可补齐，超过窗口后仍须按序交付，其后的消费不能越过洞。
func TestBoundedPlaybackReordering(t *testing.T) {
	for _, tc := range []struct {
		name           string
		count, samples int
	}{
		{"pieces", 128, 1}, {"bytes", 4, 131072},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Call{playbacks: map[uint64]*playback{}}
			w := p.playback(1)
			w.accept(windowAudio(1, tc.samples))
			for i := range tc.count {
				audio, ok := w.accept(windowAudio(uint64(i+3), tc.samples))
				if !ok {
					t.Fatal("合法分片被拒绝")
				}
				if i < tc.count-1 && len(audio) != 0 {
					t.Fatal("未到窗口上限就提前跳过缺片")
				}
				if i == tc.count-1 {
					if len(audio) != tc.count || len(w.pending) > 0 {
						t.Fatalf("窗口未释放，交付 %d，暂存 %d", len(audio), len(w.pending))
					}
					for j, a := range audio {
						if a.ChunkSeq != uint64(j+3) {
							t.Fatalf("交付乱序: %d", a.ChunkSeq)
						}
					}
				}
			}
			if audio, ok := w.accept(windowAudio(2, tc.samples)); ok || len(audio) != 0 {
				t.Fatal("迟到的片段不能倒插到播放器")
			}
			last := uint64(tc.count + 3)
			if audio, ok := w.accept(windowAudio(last, tc.samples)); !ok || len(audio) != 1 {
				t.Fatal("新片未及时交付")
			}
			w.finish(&v1.CallResponseDone{TotalChunks: last + 1, TotalSamples: (last + 1) * uint64(tc.samples)})
			w.settled = true
			a := w.ack("s", true)
			if a.GetReceivedThrough() != uint64(tc.samples) || a.PlayedThrough != nil || !a.Final || len(a.MissingChunks) != 2 || a.MissingChunks[0].FromSeq != 2 || a.MissingChunks[0].ThroughSeq != 2 || a.MissingChunks[1].FromSeq != last+1 {
				t.Fatalf("缺片或消费证据错误: %v", a)
			}
		})
	}
}

func TestPlaybackCannotClaimFinalWithPartialGaps(t *testing.T) {
	c := &Call{playbacks: map[uint64]*playback{}}
	p := c.playback(1)
	for i := uint64(2); i <= 600; i += 2 {
		p.accept(windowAudio(i, 1))
	}
	p.finish(&v1.CallResponseDone{TotalChunks: 600, TotalSamples: 600})
	p.settled = true
	a := p.ack("s", true)
	if a.Final || a.GetReceivedThrough() != 0 || len(a.MissingChunks) != 128 || a.MissingChunks[0].FromSeq != 1 {
		t.Fatalf("不能把不完整的 %d 个区间报成完整终态 final=%v", len(a.MissingChunks), a.Final)
	}
}
