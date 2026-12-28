package service

import (
	"context"
	"errors"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrHistoryChanged 仅表示外发前的最终检查发现历史已推进。不能用普通的冲突错误重试外部请求。
var ErrHistoryChanged = tracing.NewError("history_changed", "conversation changed before disclosure")

// Conversation 读取通话上下文的只读事实。对外发送前还须按目的端核权和裁剪。
func (s *Service) Conversation(ctx context.Context, st *session.State) ([]*v2.Event, error) {
	return s.history(ctx, st, 0, func(e *v2.Event) bool {
		return e.GetInputAccepted() != nil || e.GetOutputDelivered() != nil || e.GetCallTranscript() != nil || e.GetStreamEvidenceRecorded().GetEvidenceVersion() >= 1
	})
}

// DeliveredReplies 只返回指定执行的已交付回复。空执行标识没有扩大读取范围的含义。
func (s *Service) DeliveredReplies(ctx context.Context, st *session.State, execID string) ([]*v2.Event, error) {
	if execID == "" || !hasSessionAccess(ctx, st) {
		return nil, ErrNotFound
	}
	exec := st.Executions.Get(execID)
	if exec == nil {
		return nil, ErrNotFound
	}
	if st.SupersededExecs[execID] || exec.StartSeq > st.Seq {
		return nil, ErrConflict
	}
	var after uint64
	if exec.StartSeq != 0 {
		after = exec.StartSeq - 1
	}
	return s.history(ctx, st, after, func(e *v2.Event) bool {
		return e.GetOutputDelivered().GetExecId() == execID
	})
}

func (s *Service) history(ctx context.Context, st *session.State, after uint64, include func(*v2.Event) bool) ([]*v2.Event, error) {
	if s == nil || s.Store == nil || s.Store.Log == nil {
		return nil, ErrExecutionConfiguration
	}
	if !hasSessionAccess(ctx, st) || st.SessionID == "" {
		return nil, ErrNotFound
	}
	var facts []*v2.Event
	collect := func(page []*v2.Event) {
		for _, e := range page {
			if include(e) && !st.EventSuperseded(e) {
				facts = append(facts, e)
			}
		}
	}
	if page, ok := cachedFacts(st, st.SessionID, after, st.Seq); ok {
		collect(page)
	} else if err := walkFacts(ctx, s.Store.Log, st.SessionID, after, st.Seq, collect); err != nil {
		return nil, gone(st.SessionID, err)
	}
	if err := s.checkHistoryHead(ctx, st); err != nil {
		return nil, gone(st.SessionID, err)
	}
	return facts, nil
}

// AuthorizeDecisionHistory 对无状态的通话编排与冲突补读使用和初次决策相同的目的端。
func (s *Service) AuthorizeDecisionHistory(ctx context.Context, st *session.State) error {
	if st == nil || st.Target.GetTargetId() == "" {
		return policy.ErrDenied
	}
	req, err := st.DecisionDisclosure(ctx, s.AcceptRelay)
	if err != nil {
		return err
	}
	return s.authorizeHistory(ctx, st, req)
}

// AuthorizeModelHistory 供媒体与朗读在实际打开模型之前重新检查，不能沿用决策端授权。
func (s *Service) AuthorizeModelHistory(ctx context.Context, st *session.State) error {
	if st == nil {
		return ErrNotFound
	}
	req, err := st.RelayDisclosure(ctx, ExecutionModelAudience, s.AcceptRelay)
	if err != nil {
		return gone(st.SessionID, err)
	}
	return gone(st.SessionID, s.authorizeHistory(ctx, st, req))
}

func (s *Service) authorizeHistory(ctx context.Context, st *session.State, req policy.DisclosureRequest) error {
	if err := s.checkSessionAccess(ctx, st); err != nil {
		return err
	}
	evaluator := s.disclosureEvaluator()
	decision, err := evaluator.AuthorizeDisclosure(ctx, req)
	if err != nil {
		return err
	}
	if decision.Decision != policy.Allow {
		return policy.ErrDenied
	}
	if err := s.checkHistoryHead(ctx, st); err != nil {
		return err
	}
	return evaluator.CheckWindow(ctx, req)
}

func (s *Service) checkHistoryHead(ctx context.Context, st *session.State) error {
	err := s.checkLiveHead(ctx, st)
	if errors.Is(err, eventlog.ErrConflict) {
		return errors.Join(ErrHistoryChanged, err)
	}
	return err
}
