package feed

import (
	"slices"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// drafts 由订阅写口独占。提交日志和易失增量走两条队列，日志决定草稿何时失效。
type drafts struct {
	through uint64 // 订阅时投影已包含的最后一条事件，补读旧日志不能重置草稿
	initial []draftSeed
	queue   <-chan live.Delta
	emit    func(live.Delta) error
	outputs map[string]*output
	closed  bool
	pending *live.Delta
}

// 订阅只需记住各执行的代次和输出限制，不应延长整个会话投影的生命周期。
type draftFence struct {
	epoch   uint64
	blocked bool
}

type draftSeed struct {
	id    string
	fence draftFence
}

func newDrafts(st *session.State, queue <-chan live.Delta) drafts {
	// All 按执行编号升序遍历。首次收到该流的消息时二分查找，才分配可变状态。
	initial := make([]draftSeed, 0, st.Executions.Len())
	for id, exec := range st.Executions.All {
		fence := draftFence{
			epoch:   exec.ExecEpoch,
			blocked: exec.Status.Terminal() || exec.Status == session.ExecutionWaiting,
		}
		initial = append(initial, draftSeed{id: id, fence: fence})
	}
	return drafts{
		through: st.Seq,
		initial: initial,
		closed:  st.Closed != nil,
		queue:   queue,
		outputs: make(map[string]*output),
	}
}

type output struct {
	draftFence
	gate    live.Gate
	last    *live.CancelTarget // 只为可重建取消标识的草稿保留无正文的帧头
	settled uint64             // 已提交或被审核拦截的正文水位，同一 Execution epoch 内可有多轮
}

func (f *output) remember(d live.Delta) {
	if d.Generation == 0 || d.End {
		f.last = nil
		return
	}
	if f.last == nil {
		f.last = new(live.CancelTarget)
	}
	*f.last = d.CancelTarget()
}

func (ds *drafts) lookup(run string) *output {
	if f := ds.outputs[run]; f != nil {
		return f
	}
	f := &output{}
	if i, ok := slices.BinarySearchFunc(ds.initial, run, func(entry draftSeed, id string) int {
		return strings.Compare(entry.id, id)
	}); ok {
		f.draftFence = ds.initial[i].fence
	}
	ds.outputs[run] = f
	return f
}

func (ds *drafts) write(d live.Delta) error {
	f := ds.lookup(d.StreamKey())
	if d.CancelID == "" && (ds.closed || f.blocked || d.ExecEpoch < f.epoch || d.AfterSeq < f.settled) {
		return nil
	}
	if !f.gate.Accept(d) {
		return nil
	}
	if d.CancelID == "" {
		f.remember(d)
	}
	return ds.emit(d)
}

// 日志先于 peer 到达时，重建相同的取消标识。Gate 会去重。
func (ds *drafts) cancel(f *output, seq uint64, reason string) error {
	if f.last == nil || f.last.AfterSeq >= seq {
		return nil
	}
	return ds.write(f.last.Cancel(reason))
}

func (ds *drafts) before(e *v1.Event) error {
	seq := e.GetSeq()
	if seq <= ds.through {
		return nil
	}
	switch p := e.GetPayload().(type) {
	case *v1.Event_ExecutionStarted:
		m := p.ExecutionStarted
		f := ds.lookup(m.GetExecId())
		f.epoch, f.blocked = m.GetExecEpoch(), false
		if f.last != nil && f.last.ExecEpoch < f.epoch {
			return ds.cancel(f, seq, "interrupted")
		}
	case *v1.Event_ExecutionSuspended:
		m := p.ExecutionSuspended
		f := ds.lookup(m.GetExecId())
		f.blocked = true
		if m.GetReason() == "moderation" {
			return ds.cancel(f, seq, "moderation")
		}
	case *v1.Event_EffectDispatched:
		if out := p.EffectDispatched.GetOutput(); out != nil {
			return ds.finish(out.GetExecId(), 0, seq)
		}
	case *v1.Event_EffectCancelRequested:
		if m := p.EffectCancelRequested; m.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT {
			f := ds.lookup(m.GetExecId())
			f.settled = seq
			return ds.cancel(f, seq, "moderation")
		}
	case *v1.Event_ProposalAccepted:
		m := p.ProposalAccepted
		switch m.GetControlKind() {
		case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
			if err := ds.finish(m.GetExecId(), m.GetExecEpoch(), seq); err != nil {
				return err
			}
			ds.lookup(m.GetExecId()).blocked = true
		case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
			f := ds.lookup(m.GetExecId())
			f.settled, f.blocked = seq, true
			return ds.cancel(f, seq, "moderation")
		}
	case *v1.Event_ExecutionInterrupted:
		f := ds.lookup(p.ExecutionInterrupted.GetExecId())
		f.blocked = true
		return ds.cancel(f, seq, "interrupted")
	case *v1.Event_SessionClosed:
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
		if d.StreamKey() != execID || (execEpoch != 0 && d.ExecEpoch != execEpoch) || d.AfterSeq >= seq {
			ds.pending = new(d)
			break
		}
		if err := ds.write(d); err != nil {
			return err
		}
	}
	f := ds.lookup(execID)
	f.settled = seq
	if f.last != nil && f.last.AfterSeq < seq {
		f.last = nil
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
