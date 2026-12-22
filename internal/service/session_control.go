package service

import (
	"context"
	"errors"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agentview"
	"yanshi/internal/capability/capname"
	"yanshi/internal/effect"
	"yanshi/internal/metrics"
	"yanshi/internal/session"
	"yanshi/internal/tracing"
)

// Interrupt 中断 Run（用户发起）；Run 已终态时不再写入并返回 nil。
func (s *Service) Interrupt(ctx context.Context, sessionID, runID string) error {
	return s.InterruptBy(ctx, sessionID, runID, "user")
}

// InterruptBy 中断 Run，by 是中断方（RunInterrupted.by，如 "user"、委托级联的 "parent"）。中断之后撤回 Run 中已派发、
// 未完成的路由调用；撤回失败时返回错误，重试同一请求会再撤回一次（Run 已终态，不再写入）：否则被中断的父 Run 的
// 子 Run 会一直跑下去。
func (s *Service) InterruptBy(ctx context.Context, sessionID, runID, by string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	// cancel 是要撤回已派发调用的 Run：本次中断的，或此前已被中断的（重试的请求再撤回一次）；
	// interrupted 表示本次写入了中断。
	var cancel *session.Run
	var interrupted *v1.Event
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		cancel, interrupted = nil, nil
		r := st.Run(runID)
		if r == nil {
			if _, ok := st.RunSummary(runID); ok {
				return session.Decision{}, nil // 已移出投影的 Run 都是终态
			}
			return session.Decision{}, fmt.Errorf("%w: run %s", ErrNotFound, runID)
		}
		if r.Status.Terminal() {
			if r.Status == session.RunInterrupted {
				cancel = r
			}
			return session.Decision{}, nil
		}
		cancel = r
		interrupted = &v1.Event{Payload: &v1.Event_RunInterrupted{
			RunInterrupted: &v1.RunInterrupted{RunId: runID, By: by},
		}}
		return session.Decision{Events: []*v1.Event{interrupted}, Wake: wakeOnEnding(st)}, nil
	})
	if err != nil {
		return gone(sessionID, err)
	}
	if interrupted != nil {
		s.traceInterrupted(st, interrupted)
		metrics.RunsFinished.WithLabelValues("interrupted", agentview.Label(st.Agent)).Inc()
	}
	if cancel != nil {
		return errors.Join(
			s.cancelDispatched(ctx, st.Created.GetEndUser(), cancel),
			s.cancelExecutionEffects(ctx, st, runID, "interrupted"),
		)
	}
	return nil
}

func (s *Service) traceInterrupted(st *session.State, e *v1.Event) {
	if s.Tracer.Enabled() {
		if r := st.Run(e.GetRunInterrupted().GetRunId()); r != nil {
			s.Tracer.Record(tracing.RunEnd, r.RequestedAt, e.GetTime().AsTime(), tracing.Interrupted,
				tracing.Session(st.SessionID), tracing.Run(r.ID), tracing.Attempt(r.Attempt))
		}
	}
}

// wakeOnEnding 报告结束 Run 的写入是否同时唤醒 Session：委托派生的子 Session 需要它的 Worker 把终态写回父调用
// （ADR-0031）；有定时则要重新计算停放，关闭后也需到点记录 closed。
func wakeOnEnding(st *session.State) bool {
	return st.Created.GetParent() != nil || len(st.OpenSchedules()) > 0
}

// afterClose 是关闭之后的步骤：撤回被关闭中断的 Run 中已派发的调用与未了结的后台调用（ADR-0035）、在索引中记下关闭、
// 交给 Janitor 销毁沙箱工作区。每一步都幂等；任一步失败时返回错误，重试 Close 会把它们再做一遍。以前重试遇到"已关闭"
// 直接返回，失败的那一步及其后的步骤就再也不会执行。
func (s *Service) afterClose(ctx context.Context, st *session.State) error {
	if n := len(st.Runs); n > 0 && st.Runs[n-1].Status == session.RunInterrupted {
		if err := s.cancelDispatched(ctx, st.Created.GetEndUser(), st.Runs[n-1]); err != nil {
			return err
		}
	}
	if s.Nodes != nil {
		// 关闭之后后台调用不会再了结（定时仍会记录 closed 跳过）：撤回它们的投递，设备上线后不再执行。投影保留它们，重试时再撤回一次。
		for _, b := range st.Background {
			if err := s.Nodes.Cancel(ctx, st.Created.GetEndUser(), b.NodeID, b.CallID); err != nil {
				return err
			}
		}
		if s.Effects != nil {
			for effID, track := range st.EffectStates {
				if !st.DispatchedEffects[effID] || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
					continue
				}
				row, err := s.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: effID})
				if errors.Is(err, effect.ErrNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				if row.AdapterID == effect.NodeAdapterID || row.AdapterID == effect.SandboxAdapterID {
					if err := s.Nodes.Cancel(ctx, st.Created.GetEndUser(), row.Recipient, NodeEffectCallID(st.SessionID, effID)); err != nil {
						return err
					}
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

// cancelDispatched 尽力撤回 Run 中已派发、未完成的路由调用。提问不经 Inbox，无需撤回（ADR-0025）。
func (s *Service) cancelDispatched(ctx context.Context, endUser string, r *session.Run) error {
	if s.Nodes == nil {
		return nil
	}
	for _, c := range r.Calls {
		if c.Dispatched() && c.NodeID != capname.UserNodeID {
			if err := s.Nodes.Cancel(ctx, endUser, c.NodeID, c.Call.GetCallId()); err != nil {
				return err
			}
		}
	}
	return nil
}

// Close 关闭 Session（终态，不可逆）：中断活跃的 Run，追加 SessionClosed，由 Janitor 销毁沙箱工作区。
// 已关闭时无操作。
func (s *Service) Close(ctx context.Context, sessionID, by, reason string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	var interrupted *v1.Event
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
		var events []*v1.Event
		a := st.Active()
		if a != nil {
			interrupted = &v1.Event{Payload: &v1.Event_RunInterrupted{RunInterrupted: &v1.RunInterrupted{RunId: a.ID, By: by}}}
			events = append(events, interrupted)
		}
		// 进行中的 Call 随之结束；中转它的进程下一次写入时发现并挂断。
		if c := st.ActiveCall; c != nil {
			stream, facts, err := s.activeCallFacts(ctx, st)
			if err != nil {
				return session.Decision{}, err
			}
			events = append(events, conservativeCallEnd(st, stream, facts, CallEndSessionClosed)...)

		}
		events = append(events, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: by, Reason: reason}}})
		return session.Decision{Events: events, Wake: wakeOnEnding(st)}, nil
	})
	if err != nil {
		return gone(sessionID, err)
	}
	if st.Closed == nil {
		return s.SyncScheduleIndex(ctx, st)
	}
	if interrupted != nil {
		s.traceInterrupted(st, interrupted)
		metrics.RunsFinished.WithLabelValues("interrupted", agentview.Label(st.Agent)).Inc()
	}
	return s.afterClose(ctx, st)
}
