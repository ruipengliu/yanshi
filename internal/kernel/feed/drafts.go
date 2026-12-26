package feed

import (
	"math"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// drafts 由订阅写口独占。提交日志和易失增量走两条队列，日志决定草稿何时失效。
type drafts struct {
	initial *session.State
	queue   <-chan live.Delta
	emit    func(live.Delta) error
	outputs map[string]*output
	closed  bool
	pending *live.Delta
}

type output struct {
	gate     live.Gate
	last     live.Delta
	attempt  uint32
	terminal bool
	settled  uint64 // 已提交或被审核拦截的正文水位，同一 Attempt 内可有多轮
}

func (ds *drafts) lookup(run string) *output {
	if f := ds.outputs[run]; f != nil {
		return f
	}
	f := &output{}
	if r := ds.initial.Executions.Get(run); r != nil {
		if r.ExecEpoch > math.MaxUint32 {
			f.attempt, f.terminal = math.MaxUint32, true
		} else {
			f.attempt, f.terminal = uint32(r.ExecEpoch), r.Status.Terminal() || r.Status == session.ExecutionWaiting
		}
	}
	ds.outputs[run] = f
	return f
}

func (ds *drafts) write(d live.Delta) error {
	f := ds.lookup(d.StreamKey())
	if d.CancelID == "" && (ds.closed || f.terminal || d.Attempt < f.attempt || d.AfterSeq < f.settled) {
		return nil
	}
	if !f.gate.Accept(d) {
		return nil
	}
	if d.CancelID == "" {
		f.last = d
		f.last.Text, f.last.Reasoning = "", ""
	}
	return ds.emit(d)
}

// 日志先于 peer 到达时，重建相同的取消标识。Gate 会去重。
func (ds *drafts) cancel(f *output, seq uint64, reason string) error {
	if f.last.Generation == 0 || f.last.End || f.last.AfterSeq >= seq {
		return nil
	}
	return ds.write(f.last.Cancel(reason))
}

func (ds *drafts) before(e *v2.Event) error {
	seq := e.GetSeq()
	if seq <= ds.initial.Seq {
		return nil
	}
	switch p := e.GetPayload().(type) {
	case *v2.Event_ExecutionStarted:
		m := p.ExecutionStarted
		f := ds.lookup(m.GetExecId())
		epoch := m.GetExecEpoch()
		if epoch > math.MaxUint32 {
			f.attempt, f.terminal = math.MaxUint32, true
			return ds.cancel(f, seq, "interrupted")
		}
		f.attempt, f.terminal = uint32(epoch), false
		if f.last.Attempt < f.attempt {
			return ds.cancel(f, seq, "interrupted")
		}
	case *v2.Event_ExecutionSuspended:
		m := p.ExecutionSuspended
		f := ds.lookup(m.GetExecId())
		f.terminal = true
		if m.GetReason() == "moderation" {
			return ds.cancel(f, seq, "moderation")
		}
	case *v2.Event_ContentModerated:
		if p.ContentModerated.GetStage() == "output" {
			f := ds.lookup(p.ContentModerated.GetExecId())
			f.settled = seq
			return ds.cancel(f, seq, "moderation")
		}
	case *v2.Event_OutputDelivered:
		return ds.finish(p.OutputDelivered.GetExecId(), 0, seq)
	case *v2.Event_OutputBlocked:
		f := ds.lookup(p.OutputBlocked.GetExecId())
		f.settled = seq
		return ds.cancel(f, seq, "moderation")
	case *v2.Event_ProposalAccepted:
		m := p.ProposalAccepted
		switch m.GetControlKind() {
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
			if err := ds.finish(m.GetExecId(), m.GetExecEpoch(), seq); err != nil {
				return err
			}
			ds.lookup(m.GetExecId()).terminal = true
		}
	case *v2.Event_ExecutionInterrupted:
		f := ds.lookup(p.ExecutionInterrupted.GetExecId())
		f.terminal = true
		return ds.cancel(f, seq, "interrupted")
	case *v2.Event_SessionClosed:
		ds.closed = true
	}
	return nil
}

// Worker 先发布 End 再提交。只处理已排队的同一条执行流，不等迟到的帧，不合成 End。
// 读到下一条时暂存一帧，等对应的提交或本批日志处理完再交付。
func (ds *drafts) finish(execID string, execEpoch uint64, seq uint64) error {
	n := len(ds.queue)
	if ds.pending != nil {
		n++
	}
	for range n {
		d, ok := ds.take()
		if !ok {
			break
		}
		if d.StreamKey() != execID || (execEpoch != 0 && (execEpoch > math.MaxUint32 || d.Attempt != uint32(execEpoch))) || d.AfterSeq >= seq {
			ds.pending = new(d)
			break
		}
		if err := ds.write(d); err != nil {
			return err
		}
	}
	f := ds.lookup(execID)
	f.settled = seq
	if f.last.AfterSeq < seq {
		f.last = live.Delta{}
	}
	return nil
}

func (ds *drafts) take() (live.Delta, bool) {
	if ds.pending != nil {
		d := *ds.pending
		ds.pending = nil
		return d, true
	}
	// 控制消息可以挤掉排队帧，队列长度只是上限。
	select {
	case d, ok := <-ds.queue:
		return d, ok
	default:
		return live.Delta{}, false
	}
}

func (ds *drafts) flush() error {
	if ds.pending == nil {
		return nil
	}
	d, _ := ds.take()
	return ds.write(d)
}
