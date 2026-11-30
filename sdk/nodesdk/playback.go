package nodesdk

import (
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
)

// 回报周期须短于网关的默认 300 ms 聚合窗口。
const playbackAckInterval = 100 * time.Millisecond

type playback struct {
	generation          uint64
	nextChunk           uint64
	received, maxSample uint64
	maxChunk, textChunk uint64
	continuous          bool
	pending             map[uint64]*v1.CallOutputAudio
	gaps                []*v1.StreamSequenceRange
	frozen              bool
	done                *v1.CallResponseDone
	played              *uint64
	cancel              *v1.StreamCancelled
	cancelAt            time.Time
	stopElapsed         *uint64
	settled, dirty      bool
	controlPending      bool
	ackSeq              uint64
}

func (p *playback) accept(audio *v1.CallOutputAudio) ([]*v1.CallOutputAudio, bool) {
	seq, start, end := audio.GetChunkSeq(), audio.GetStartSample(), audio.GetEndSample()
	pcmLen := len(audio.GetPcm())
	if p.done != nil || p.settled || p.cancel != nil || seq < p.nextChunk || p.pending[seq] != nil ||
		end <= start || pcmLen%2 != 0 || end-start != uint64(pcmLen/2) {
		return nil, false
	}
	p.pending[seq] = audio
	p.maxChunk = max(p.maxChunk, seq)
	p.maxSample = max(p.maxSample, end)
	var ready []*v1.CallOutputAudio
	for chunk := p.pending[p.nextChunk]; chunk != nil; chunk = p.pending[p.nextChunk] {
		delete(p.pending, p.nextChunk)
		p.nextChunk++
		p.continuous = p.continuous && chunk.GetStartSample() == p.received
		if p.continuous {
			p.received = chunk.GetEndSample()
		}
		ready = append(ready, chunk)
	}
	return ready, true
}

func (p *playback) finish(done *v1.CallResponseDone) []*v1.CallOutputAudio {
	p.done = done
	seqs := p.pendingSeqs()
	ready := make([]*v1.CallOutputAudio, 0, len(seqs))
	for _, seq := range seqs {
		ready = append(ready, p.pending[seq])
	}
	p.abandonPending()
	return ready
}

func (p *playback) abandonPending() {
	if p.frozen {
		return
	}
	p.gaps = p.missing()
	p.frozen = true
	clear(p.pending)
}

func (p *playback) pendingSeqs() []uint64 {
	seqs := make([]uint64, 0, len(p.pending))
	for seq := range p.pending {
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)
	return seqs
}

func (p *playback) missing() []*v1.StreamSequenceRange {
	if p.frozen {
		return p.gaps
	}
	var gaps []*v1.StreamSequenceRange
	next := p.nextChunk
	for _, seq := range p.pendingSeqs() {
		if next < seq {
			gaps = append(gaps, &v1.StreamSequenceRange{FromSeq: next, ThroughSeq: seq - 1})
		}
		if seq == ^uint64(0) {
			return gaps
		}
		next = seq + 1
	}
	total := p.maxChunk
	if p.done != nil {
		total = p.done.GetTotalChunks()
	}
	if next <= total {
		gaps = append(gaps, &v1.StreamSequenceRange{FromSeq: next, ThroughSeq: total})
	}
	return gaps
}

func (p *playback) ack(streamID string, receivedAck bool) *v1.PlaybackAck {
	p.ackSeq++
	missing := p.missing()
	d := p.done
	ack := &v1.PlaybackAck{
		StreamId: streamID, Generation: p.generation, AckSeq: p.ackSeq, PlayedThrough: p.played,
		MissingChunks: missing, StopElapsedUs: p.stopElapsed,
		Final: p.settled && d != nil && d.GetTotalChunks() >= p.maxChunk && d.GetTotalSamples() >= p.maxSample &&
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
