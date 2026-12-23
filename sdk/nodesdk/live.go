package nodesdk

import (
	"slices"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// liveGenerations 由接收 goroutine 独占。最近的流保留代次水位，以便过滤重订阅和取消后的迟到帧。
type liveGenerations struct {
	streams map[string]liveGeneration
	recent  []string
}

type liveGeneration struct {
	generation, chunk uint64
	closed            bool
}

func (l *liveGenerations) remember(id string, g liveGeneration) {
	if l.streams == nil {
		l.streams = map[string]liveGeneration{}
	}
	if i := slices.Index(l.recent, id); i >= 0 {
		l.recent = slices.Delete(l.recent, i, i+1)
	}
	l.recent = append(l.recent, id)
	l.streams[id] = g
	if len(l.recent) > 64 {
		delete(l.streams, l.recent[0])
		l.recent = l.recent[1:]
	}
}

func (l *liveGenerations) delta(d *v2.LiveDelta) bool {
	id, gen, chunk := d.GetStreamId(), d.GetGeneration(), d.GetChunkSeq()
	if gen == 0 {
		return true
	}
	if id == "" {
		return false
	}
	p := l.streams[id]
	if gen < p.generation || (gen == p.generation && (p.closed ||
		(!d.GetEnd() && (chunk < p.chunk || (chunk == p.chunk && !d.GetSnapshot()))))) {
		return false
	}
	l.remember(id, liveGeneration{generation: gen, chunk: chunk, closed: d.GetEnd()})
	return true
}

func (l *liveGenerations) cancel(cancel *v2.StreamCancelled) bool {
	id, gen := cancel.GetStreamId(), cancel.GetGeneration()
	p := l.streams[id]
	if gen < p.generation || (gen == p.generation && p.closed) {
		return false
	}
	l.remember(id, liveGeneration{generation: gen, closed: true})
	return true
}

func (l *liveGenerations) event(e *v2.Event) {
	var execID string
	switch p := e.GetPayload().(type) {
	case *v2.Event_ProposalAccepted:
		switch p.ProposalAccepted.GetControlKind() {
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
			execID = p.ProposalAccepted.GetExecId()
		}
	case *v2.Event_ExecutionInterrupted:
		execID = p.ExecutionInterrupted.GetExecId()
	}
	if execID != "" {
		l.remember(execID, liveGeneration{generation: ^uint64(0), closed: true})
	}
}
