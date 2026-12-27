package runtime

import (
	"context"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 提醒仅使用这次同步实际应用的事件，避免二次读取不同时间点的日志。
func (w *Worker) syncAndNotify(ctx context.Context) error {
	events, err := w.cfg.Store.SyncEvents(ctx, w.st)
	if err != nil {
		return err
	}
	w.notifyCommitted(events)
	return nil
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
			n.ExecID = p.ApprovalRequested.GetExecId()
			n.CallID = p.ApprovalRequested.GetEffectId()
		case *v2.Event_InteractionOpened:
			n.Kind = notify.Interaction
			n.ExecID = p.InteractionOpened.GetExecId()
			n.CallID = p.InteractionOpened.GetInteractionId()
		case *v2.Event_ProposalAccepted, *v2.Event_EffectEvidenceRecorded:
			// DONE 仍可能在审核或外部派发时失败。只在第一个可报告结果的事件上提醒。
			var exec *session.Execution
			if proposal := e.GetProposalAccepted(); proposal != nil {
				exec = w.st.Executions.Get(proposal.GetExecId())
			} else {
				exec = w.st.EffectOwner(e.GetEffectEvidenceRecorded().GetEffectId())
			}
			if exec == nil || exec.FirstResultSeq == 0 || e.GetSeq() != exec.FirstResultSeq ||
				exec.RequestedAt.IsZero() || e.GetTime() == nil || e.GetTime().AsTime().Sub(exec.RequestedAt) < w.cfg.NotifyRunsAfter {
				continue
			}
			n.Kind = notify.ExecutionFinished
			n.ExecID = exec.ExecID
			n.Failed = exec.Status == session.ExecutionFailed
		default:
			continue
		}
		w.cfg.Notify.Notify(context.Background(), n)
	}
}
