package service

import (
	"context"
	"errors"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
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
// 中断之后撤回该执行中已派发、未完成的外部效果；撤回失败时返回错误，重试会再次撤回。
func (s *Service) InterruptExecution(ctx context.Context, sessionID, execID, by string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	var cancel bool
	var interrupted *v1.Event
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		var decision core.Decision
		var planErr error
		decision, interrupted, cancel, planErr = core.PlanInterrupt(st, execID, by)
		return session.DecisionFromCore(decision), planErr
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

// afterClose 是关闭之后的步骤：撤回已派发未了结的外部效果、在索引中记下关闭、
// 交给 Janitor 触发后续清理与归档。每一步都幂等；任一步失败时返回错误，重试 Close 会再做一遍。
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

// Close 关闭 Session（终态，不可逆）：中断活跃的执行，追加 SessionClosed，交由 Janitor 推进后续生命周期动作。
// 已关闭时无操作。
func (s *Service) Close(ctx context.Context, sessionID, by, reason string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	var interrupted []*v1.Event
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		var decision core.Decision
		decision, interrupted = core.PlanClose(st, by, reason)
		return session.DecisionFromCore(decision), nil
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

// enqueueJanitor 让 Janitor 清理 Session；清理不急，一律为 Background。
func (s *Service) enqueueJanitor(ctx context.Context, sessionID, businessLine string) error {
	if s.Janitor == nil {
		return nil
	}
	return s.Janitor.Enqueue(ctx, sessionID, workqueue.Class{BusinessLine: businessLine, Priority: workqueue.Background})
}

// Delete 删除 Session：写入删除记录（立即对外不可见），由 Janitor 在后台清除全部数据。
// 已删除时无操作。requestID 非空表示属于一次按 EndUser 的删除请求。
func (s *Service) Delete(ctx context.Context, sessionID, reason, requestID string) error {
	if s.Deletions == nil {
		return fmt.Errorf("%w: deletion is not configured", ErrInvalid)
	}
	businessLine := ""
	if st, err := s.Store.Load(ctx, sessionID); err == nil && st.Created != nil {
		businessLine = st.Created.GetBusinessLine()
	} else if s.Index != nil {
		if x, err := s.Index.LookupSession(ctx, sessionID); err == nil {
			businessLine = x.BusinessLine
		}
	}
	if businessLine == "" {
		return fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	return s.markDeletion(ctx, sessionID, businessLine, reason, requestID)
}

func (s *Service) markDeletion(ctx context.Context, sessionID, businessLine, reason, requestID string) error {
	if _, err := s.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sessionID, BusinessLine: businessLine,
		Reason: reason, RequestID: requestID, RequestedAt: s.Store.Clock.Now()}); err != nil {
		return err
	}
	return s.afterDeletionMark(ctx, sessionID, businessLine)
}

func (s *Service) afterDeletionMark(ctx context.Context, sessionID, businessLine string) error {
	var blockErr error
	if artifacts, ok := s.Artifacts.(interface {
		BlockSession(context.Context, string) error
	}); ok {
		blockErr = artifacts.BlockSession(ctx, sessionID)
	}
	return errors.Join(blockErr, s.enqueueJanitor(ctx, sessionID, businessLine))
}

// DeleteEndUser 先写删除屏障，再清理该业务线下的 Session 与登记的 EndUser 数据，返回删除请求 ID。
func (s *Service) DeleteEndUser(ctx context.Context, businessLine, endUser string, removers ...UserDataRemover) (string, error) {
	if s.Index == nil || s.Deletions == nil {
		return "", fmt.Errorf("%w: deletion is not configured", ErrInvalid)
	}
	b, err := s.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: businessLine, EndUser: endUser,
		RequestID: "del_" + s.Store.IDs(), RequestedAt: s.Store.Clock.Now()})
	if err != nil {
		return "", err
	}
	req := &lifecycle.Request{ID: b.RequestID, BusinessLine: businessLine, CreatedAt: b.RequestedAt}
	if err := s.Deletions.CreateRequest(ctx, req); err != nil {
		return "", err
	}
	if b.Sealed {
		return req.ID, nil
	}
	ids, err := s.Index.IDsOf(ctx, businessLine, endUser)
	if err != nil {
		return "", err
	}
	// 清除之前保存 ID；已单独删除过的 Session 也必须等到其 Janitor 完成。
	if err := s.Deletions.AddEndUserSessions(ctx, b, ids); err != nil {
		return "", err
	}
	for _, id := range ids {
		if err := s.Delete(ctx, id, "account_deletion", req.ID); err != nil && !errors.Is(err, ErrNotFound) {
			return "", err
		}
	}
	if s.EndUserData != nil {
		for _, h := range s.EndUserData() {
			if err := h.Delete(ctx, businessLine, endUser); err != nil {
				return "", fmt.Errorf("delete %s: %w", h.Name, err)
			}
			if h.Invalidate != nil {
				h.Invalidate(businessLine, endUser)
			}
		}
	}
	for _, r := range removers {
		if r != nil {
			if err := r.DeleteEndUser(ctx, businessLine, endUser); err != nil {
				return "", err
			}
		}
	}
	if err := s.Deletions.SealEndUser(ctx, b); err != nil {
		return "", err
	}
	return req.ID, nil
}

// UserDataRemover 删除 EndUser 在业务线下的一类数据（注销账号时调用）。
type UserDataRemover interface {
	DeleteEndUser(ctx context.Context, businessLine, endUser string) error
}

// DeletionRequest 先用控制库中的业务线授权，再汇总进度，避免越权查询触发其他分片。
func (s *Service) DeletionRequest(ctx context.Context, businessLine, id string) (*lifecycle.Request, error) {
	if progress, ok := s.Deletions.(lifecycle.RequestProgress); ok {
		r, err := progress.RequestInfo(ctx, id)
		if err != nil {
			return nil, err
		}
		if r.BusinessLine != businessLine {
			return nil, lifecycle.ErrNotFound
		}
		r.Sessions, r.Completed, err = progress.CountRequest(ctx, id)
		if err != nil {
			return nil, err
		}
		return r, nil
	}
	// 保留未提供分片进度接口的单库替身；生产装配的所有实现都走上面的先授权路径。
	r, err := s.Deletions.Request(ctx, id)
	if err != nil {
		return nil, err
	}
	if r.BusinessLine != businessLine {
		return nil, lifecycle.ErrNotFound
	}
	return r, nil
}
