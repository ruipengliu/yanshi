package service

import (
	"context"
	"errors"
	"fmt"
	"slices"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func targetLabel(ref *v2.TargetRef) string {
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

// InterruptBy 与 InterruptExecution 等价，保留调用兼容性。
func (s *Service) InterruptBy(ctx context.Context, sessionID, execID, by string) error {
	return s.InterruptExecution(ctx, sessionID, execID, by)
}

// InterruptExecution 中断执行，by 是中断方（如 "user"、委托级联的 "parent"）。
// 中断之后撤回该执行中已派发、未完成的节点/沙箱效果；撤回失败时返回错误，重试会再次撤回。
func (s *Service) InterruptExecution(ctx context.Context, sessionID, execID, by string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	var cancel bool
	var interrupted *v2.Event
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		cancel, interrupted = false, nil
		exec := st.Executions[execID]
		if exec == nil {
			return session.Decision{}, fmt.Errorf("%w: execution %s", ErrNotFound, execID)
		}
		if exec.Status.Terminal() && !(exec.Status == session.ExecutionDone && len(exec.PendingEffectIDs(st)) > 0) {
			if exec.Status == session.ExecutionInterrupted {
				cancel = true
			}
			return session.Decision{}, nil
		}
		cancel = true
		interrupted = &v2.Event{Payload: &v2.Event_ExecutionInterrupted{
			ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: execID, By: by},
		}}
		return session.Decision{Events: []*v2.Event{interrupted}, Wake: wakeOnEnding(st)}, nil
	})
	if err != nil {
		return gone(sessionID, err)
	}
	if interrupted != nil {
		s.traceInterrupted(st, interrupted)
		metrics.RunsFinished.WithLabelValues("interrupted", targetLabel(st.Target)).Inc()
	}
	if cancel {
		return s.cancelExecutionEffects(ctx, st, execID, "interrupted")
	}
	return nil
}

func (s *Service) traceInterrupted(st *session.State, e *v2.Event) {
	if s.Tracer.Enabled() {
		if exec := st.Executions[e.GetExecutionInterrupted().GetExecId()]; exec != nil {
			s.Tracer.Record(tracing.RunEnd, exec.RequestedAt, e.GetTime().AsTime(), tracing.Interrupted,
				tracing.Session(st.SessionID), tracing.Run(exec.ExecID), tracing.ExecEpoch(exec.ExecEpoch))
		}
	}
}

// wakeOnEnding 报告结束执行的写入是否同时唤醒 Session：委托派生的子 Session 需要它的 Worker 把终态写回父效果
// （ADR-0031）；有定时则要重新计算停放，关闭后也需到点记录 closed。
func wakeOnEnding(st *session.State) bool {
	return st.Created.GetParent() != nil || len(st.OpenSchedules()) > 0
}

// afterClose 是关闭之后的步骤：撤回已派发未了结的节点/沙箱效果、在索引中记下关闭、
// 交给 Janitor 销毁沙箱工作区。每一步都幂等；任一步失败时返回错误，重试 Close 会再做一遍。
func (s *Service) afterClose(ctx context.Context, st *session.State) error {
	if s.Effects != nil && (s.Nodes != nil || s.CancelChild != nil) {
		effIDs := make([]string, 0, len(st.EffectStates))
		for effID := range st.EffectStates {
			effIDs = append(effIDs, effID)
		}
		slices.Sort(effIDs)
		for _, effID := range effIDs {
			track := st.EffectStates[effID]
			if !st.DispatchedEffects[effID] || track.OutcomeKnowledge != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
				continue
			}
			row, err := s.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: effID})
			if errors.Is(err, effect.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if (row.AdapterID == effect.NodeAdapterID || row.AdapterID == effect.SandboxAdapterID) && s.Nodes != nil {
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
	var interrupted []*v2.Event
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		interrupted = nil
		if st.Closed != nil {
			return session.Decision{}, nil // 已关闭（如重试的 Close）：仍做一遍关闭之后的步骤
		}
		// 必须在乐观并发决策中复查，避免 Janitor 读取后新建定时被误关。
		if by == "retention" && reason == "idle" {
			if _, active := st.NextScheduleDue(); active {
				return session.Decision{}, nil
			}
		}
		var events []*v2.Event
		execIDs := make([]string, 0, len(st.Executions))
		for execID := range st.Executions {
			execIDs = append(execIDs, execID)
		}
		slices.Sort(execIDs)
		for _, execID := range execIDs {
			exec := st.Executions[execID]
			if !exec.Status.Terminal() {
				ev := &v2.Event{Payload: &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: exec.ExecID, By: by}}}
				interrupted = append(interrupted, ev)
				events = append(events, ev)
			}
		}
		// 进行中的 Call 随之结束；中转它的进程下一次写入时发现并挂断。
		if c := st.ActiveCall; c != nil {
			stream, facts, err := s.activeCallFacts(ctx, st)
			if err != nil {
				return session.Decision{}, err
			}
			events = append(events, conservativeCallEnd(st, stream, facts, CallEndSessionClosed)...)
		}
		events = append(events, &v2.Event{Payload: &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{By: by, Reason: reason}}})
		return session.Decision{Events: events, Wake: wakeOnEnding(st)}, nil
	})
	if err != nil {
		return gone(sessionID, err)
	}
	if st.Closed == nil {
		return s.SyncScheduleIndex(ctx, st)
	}
	for _, ev := range interrupted {
		s.traceInterrupted(st, ev)
		metrics.RunsFinished.WithLabelValues("interrupted", targetLabel(st.Target)).Inc()
	}
	return s.afterClose(ctx, st)
}
