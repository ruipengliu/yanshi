package service

import (
	"context"
	"errors"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func targetLabel(ref *v1.TargetRef) string {
	if ref == nil || ref.GetTargetId() == "" {
		return "unknown"
	}
	if ref.GetVersion() == "" {
		return ref.GetTargetId()
	}
	return ref.GetTargetId() + "@" + ref.GetVersion()
}

// Interrupt 中断执行（用户发起）；执行已终态时不再写入并返回 nil。
func (s *Service) Interrupt(ctx context.Context, sessionID, execID string) error {
	return s.InterruptExecution(ctx, sessionID, execID, "user")
}

// InterruptExecution 中断执行，by 是中断方（如 "user"、委托级联的 "parent"）。
// 中断之后撤回该执行中已派发、未完成的节点/沙箱效果；撤回失败时返回错误，重试会再次撤回。
func (s *Service) InterruptExecution(ctx context.Context, sessionID, execID, by string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	var cancel bool
	var interrupted *v1.Event
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		var decision session.Decision
		var planErr error
		decision, interrupted, cancel, planErr = transition.PlanInterrupt(st, execID, by)
		return decision, planErr
	})
	if err != nil {
		return gone(sessionID, err)
	}
	if interrupted != nil {
		s.traceInterrupted(st, interrupted)
		metrics.ExecutionsFinished.WithLabelValues("interrupted", targetLabel(st.Target)).Inc()
	}
	if cancel {
		return s.cancelExecutionEffects(ctx, st, execID, "interrupted")
	}
	return nil
}

func (s *Service) traceInterrupted(st *session.State, e *v1.Event) {
	if s.Tracer.Enabled() {
		if exec := st.Executions.Get(e.GetExecutionInterrupted().GetExecId()); exec != nil {
			s.Tracer.Record(tracing.ExecEnd, exec.RequestedAt, e.GetTime().AsTime(), tracing.Interrupted,
				tracing.Session(st.SessionID), tracing.Exec(exec.ExecID), tracing.ExecEpoch(exec.ExecEpoch))
		}
	}
}

// afterClose 是关闭之后的步骤：撤回已派发未了结的节点/沙箱效果、在索引中记下关闭、
// 交给 Janitor 销毁沙箱工作区。每一步都幂等；任一步失败时返回错误，重试 Close 会再做一遍。
func (s *Service) afterClose(ctx context.Context, st *session.State) error {
	if s.Effects != nil && (s.Nodes != nil || s.CancelChild != nil) {
		for effID, track := range st.EffectStates.All {
			if !track.Dispatched || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
				continue
			}
			row, err := s.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: effID})
			if errors.Is(err, effect.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if row.AdapterID == effect.NodeAdapterID && s.Nodes != nil {
				if err := s.Nodes.Cancel(ctx, st.Created.GetEndUser(), row.Recipient, NodeEffectCallID(st.SessionID, effID)); err != nil {
					return err
				}
			}
			if row.AdapterID == effect.ChildExecutionAdapterID && s.CancelChild != nil {
				if err := s.CancelChild(ctx, st.SessionID, effID, st.Created.GetEndUser()); err != nil {
					return err
				}
			}
		}
	}
	if s.Index != nil {
		if err := s.Index.MarkClosed(ctx, st.Created.GetEndUser(), st.SessionID, s.Store.Clock.Now()); err != nil {
			return err
		}
	}
	return s.enqueueJanitor(ctx, st.SessionID, st.Created.GetBusinessLine())
}

// Close 关闭 Session（终态，不可逆）：中断活跃的执行，追加 SessionClosed，由 Janitor 销毁沙箱工作区。
// 已关闭时无操作。
func (s *Service) Close(ctx context.Context, sessionID, by, reason string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	var interrupted []*v1.Event
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		var decision session.Decision
		decision, interrupted = transition.PlanClose(st, by, reason)
		return decision, nil
	})
	if err != nil {
		return gone(sessionID, err)
	}
	if st.Closed == nil {
		return s.SyncScheduleIndex(ctx, st)
	}
	for _, ev := range interrupted {
		s.traceInterrupted(st, ev)
		metrics.ExecutionsFinished.WithLabelValues("interrupted", targetLabel(st.Target)).Inc()
	}
	return s.afterClose(ctx, st)
}
