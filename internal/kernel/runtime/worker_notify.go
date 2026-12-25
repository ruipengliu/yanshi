package runtime

import (
	"context"
	"math"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// notifyRange 读取 (afterSeq, upToSeq] 区间新提交的事件并发出提醒。
func (w *Worker) notifyRange(ctx context.Context, afterSeq, upToSeq uint64) {
	if w.cfg.Notify == nil || w.st == nil || upToSeq <= afterSeq {
		return
	}
	span := upToSeq - afterSeq
	if span > math.MaxInt {
		w.cfg.Logger.Warn("event range exceeds limit for notification", "session", w.st.SessionID)
		return
	}
	events, err := w.cfg.Store.Log.Read(ctx, w.st.SessionID, afterSeq, int(span))
	if err != nil {
		w.cfg.Logger.Warn("read events for notification failed", "session", w.st.SessionID, "err_code", tracing.ErrorCode(err))
		return
	}
	w.notifyCommitted(events)
}

// notifyCommitted 为刚写入的、需要 EndUser 注意的事件发出提醒。只在写入时发一次：
// 挂起后的重复检查、接管后的重放都不会再发（提醒本身是尽力而为的）。
func (w *Worker) notifyCommitted(events []*v2.Event) {
	if w.cfg.Notify == nil || w.st == nil || w.st.Created == nil {
		return
	}
	base := notify.Notification{
		BusinessLine: w.st.Created.GetBusinessLine(),
		EndUser:      w.st.Created.GetEndUser(),
		SessionID:    w.st.SessionID,
	}
	for _, e := range events {
		n := base
		switch p := e.GetPayload().(type) {
		case *v2.Event_ApprovalRequested:
			n.Kind = notify.Approval
			n.RunID = p.ApprovalRequested.GetExecId()
			n.CallID = p.ApprovalRequested.GetEffectId()
		case *v2.Event_InteractionOpened:
			n.Kind = notify.Question
			n.RunID = p.InteractionOpened.GetExecId()
			n.CallID = p.InteractionOpened.GetInteractionId()
		case *v2.Event_ProposalAccepted:
			kind := p.ProposalAccepted.GetControlKind()
			if kind != v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE && kind != v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL {
				continue
			}
			execID := p.ProposalAccepted.GetExecId()
			exec := w.st.Executions[execID]
			if exec == nil || exec.RequestedAt.IsZero() || e.GetTime() == nil || e.GetTime().AsTime().Sub(exec.RequestedAt) < w.cfg.NotifyRunsAfter {
				continue
			}
			n.Kind = notify.RunFinished
			n.RunID = execID
			n.Failed = kind == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL
		default:
			continue
		}
		w.cfg.Notify.Notify(context.Background(), n)
	}
}
