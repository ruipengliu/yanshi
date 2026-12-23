package nodesdk

import (
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// 回报周期须短于网关的默认 300 ms 聚合窗口。
const playbackAckInterval = 100 * time.Millisecond

// 限制一次乱序等待占用的片数和 PCM 字节数。缺口上限与网关的播放证据窗口一致。
const (
	maxPendingAudioChunks = 128
	maxPendingAudioBytes  = 1 << 20
	maxPlaybackGaps       = 128
)

type playback struct {
	generation          uint64
	nextChunk           uint64
	received, maxSample uint64
	maxChunk, textChunk uint64
	continuous          bool
	pending             map[uint64]*v2.CallOutputAudio
	gaps                []*v2.StreamSequenceRange
	gapsIncomplete      bool
	pendingBytes        int
	done                *v2.CallResponseDone
	played              *uint64
	cancel              *v2.StreamCancelled
	cancelAt            time.Time
	stopElapsed         *uint64
	settled, dirty      bool
	controlPending      bool
	ackSeq              uint64
}

func (p *playback) accept(audio *v2.CallOutputAudio) ([]*v2.CallOutputAudio, bool) {
	seq, start, end := audio.GetChunkSeq(), audio.GetStartSample(), audio.GetEndSample()
	pcmLen := len(audio.GetPcm())
	if p.done != nil || p.settled || p.cancel != nil || p.nextChunk == 0 || seq < p.nextChunk || p.pending[seq] != nil ||
		end <= start || pcmLen%2 != 0 || end-start != uint64(pcmLen/2) {
		return nil, false
	}
	p.pending[seq] = audio
	p.pendingBytes += pcmLen
	p.maxChunk = max(p.maxChunk, seq)
	p.maxSample = max(p.maxSample, end)
	var ready []*v2.CallOutputAudio
	for chunk := p.pending[p.nextChunk]; chunk != nil; chunk = p.pending[p.nextChunk] {
		delete(p.pending, p.nextChunk)
		p.pendingBytes -= len(chunk.GetPcm())
		p.nextChunk++
		p.continuous = p.continuous && chunk.GetStartSample() == p.received
		if p.continuous {
			p.received = chunk.GetEndSample()
		}
		ready = append(ready, chunk)
	}
	if len(p.pending) >= maxPendingAudioChunks || p.pendingBytes >= maxPendingAudioBytes {
		ready = append(ready, p.releasePending()...)
	}
	return ready, true
}

func (p *playback) finish(done *v2.CallResponseDone) []*v2.CallOutputAudio {
	p.done = done
	return p.releasePending()
}

// 缺口已无法继续等待，按片号交付后续音频。连续水位永久停在第一个洞，迟到的旧片不能倒插。
func (p *playback) releasePending() []*v2.CallOutputAudio {
	if len(p.pending) == 0 {
		return nil
	}
	seqs := p.pendingSeqs()
	p.gaps, p.gapsIncomplete = p.missing(seqs, p.maxChunk)
	p.continuous = false
	p.nextChunk = p.maxChunk + 1
	ready := make([]*v2.CallOutputAudio, 0, len(seqs))
	for _, seq := range seqs {
		ready = append(ready, p.pending[seq])
	}
	clear(p.pending)
	p.pendingBytes = 0
	return ready
}

func (p *playback) pendingSeqs() []uint64 {
	seqs := make([]uint64, 0, len(p.pending))
	for seq := range p.pending {
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)
	return seqs
}

func (p *playback) missing(seqs []uint64, total uint64) ([]*v2.StreamSequenceRange, bool) {
	// 临时 ACK 的缺口可能被补齐，不能写回已交付窗口或修改在途 ACK。
	gaps := slices.Clip(p.gaps)
	if p.gapsIncomplete || p.nextChunk == 0 {
		return gaps, p.gapsIncomplete
	}
	next := p.nextChunk
	for _, seq := range seqs {
		if next < seq {
			if len(gaps) >= maxPlaybackGaps {
				return gaps, true
			}
			gaps = append(gaps, &v2.StreamSequenceRange{FromSeq: next, ThroughSeq: seq - 1})
		}
		next = seq + 1
	}
	if next != 0 && next <= total {
		if len(gaps) >= maxPlaybackGaps {
			return gaps, true
		}
		gaps = append(gaps, &v2.StreamSequenceRange{FromSeq: next, ThroughSeq: total})
	}
	return gaps, false
}

func (p *playback) ack(streamID string, receivedAck bool) *v2.PlaybackAck {
	p.ackSeq++
	d := p.done
	total := p.maxChunk
	if d != nil {
		total = d.GetTotalChunks()
	}
	missing, incomplete := p.missing(p.pendingSeqs(), total)
	ack := &v2.PlaybackAck{
		StreamId: streamID, Generation: p.generation, AckSeq: p.ackSeq, PlayedThrough: p.played,
		MissingChunks: missing, StopElapsedUs: p.stopElapsed,
		Final: !incomplete && p.settled && d != nil && d.GetTotalChunks() >= p.maxChunk && d.GetTotalSamples() >= p.maxSample &&
			(len(missing) > 0 || d.GetTotalSamples() == p.received),
	}
	if receivedAck {
		ack.ReceivedThrough = proto.Uint64(p.received)
	}
	if p.settled {
		ack.CancelId = p.cancel.GetCancelId()
	}
	return ack
}
