package feed

import (
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/live"
	"yanshi/internal/session"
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
	if r, ok := ds.initial.RunSummary(run); ok {
		f.attempt, f.terminal = r.Attempt, r.Status.Terminal() || r.Status == session.RunSuspended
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

func (ds *drafts) before(e *v1.Event) error {
	seq := e.GetSeq()
	if seq <= ds.initial.Seq {
		return nil
	}
	switch p := e.GetPayload().(type) {
	case *v1.Event_AttemptStarted:
		f := ds.lookup(p.AttemptStarted.GetRunId())
		f.attempt, f.terminal = p.AttemptStarted.GetAttempt(), false
		if f.last.Attempt < f.attempt {
			return ds.cancel(f, seq, "interrupted")
		}
	case *v1.Event_RunSuspended:
		f := ds.lookup(p.RunSuspended.GetRunId())
		f.terminal = true
		if p.RunSuspended.GetReason() == session.SuspendModeration {
			return ds.cancel(f, seq, "moderation")
		}
	case *v1.Event_ContentModerated:
		if p.ContentModerated.GetStage() == "output" {
			f := ds.lookup(p.ContentModerated.GetRunId())
			f.settled = seq
			return ds.cancel(f, seq, "moderation")
		}
	case *v1.Event_AssistantMessage:
		return ds.finish(p.AssistantMessage, seq)
	case *v1.Event_RunCompleted:
		ds.lookup(p.RunCompleted.GetRunId()).terminal = true
	case *v1.Event_RunFailed:
		ds.lookup(p.RunFailed.GetRunId()).terminal = true
	case *v1.Event_RunInterrupted:
		f := ds.lookup(p.RunInterrupted.GetRunId())
		f.terminal = true
		return ds.cancel(f, seq, "interrupted")
	case *v1.Event_SessionClosed:
		ds.closed = true
	}
	return nil
}

// Worker 先发布 End 再提交。只处理已排队的同一条消息，不等迟到的帧，不合成 End。
// 读到下一条时暂存一帧，等对应的提交或本批日志处理完再交付。
func (ds *drafts) finish(m *v1.AssistantMessage, seq uint64) error {
	n := len(ds.queue)
	if ds.pending != nil {
		n++
	}
	for range n {
		d, ok := ds.take()
		if !ok {
			break
		}
		if d.StreamKey() != m.GetRunId() || d.Attempt != m.GetAttempt() || d.AfterSeq >= seq {
			ds.pending = new(d)
			break
		}
		if err := ds.write(d); err != nil {
			return err
		}
	}
	f := ds.lookup(m.GetRunId())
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
