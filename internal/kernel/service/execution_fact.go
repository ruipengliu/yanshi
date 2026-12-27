package service

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 日志页可能被并发读取。直接构造不含恢复状态的事实，避免先复制整份快照再丢弃。
// 未知字段沿用 proto.Clone 的保留语义，新增可见字段时同步下列投影。
func cloneExecutionFact(e *v2.Event) *v2.Event {
	p := e.GetProposalAccepted()
	if p == nil {
		return proto.CloneOf(e)
	}
	fact := &v2.Event{
		Id: e.Id, SessionId: e.SessionId, Seq: e.Seq,
		Time: proto.CloneOf(e.Time), Envelope: proto.CloneOf(e.Envelope),
	}
	fact.ProtoReflect().SetUnknown(slices.Clone(e.ProtoReflect().GetUnknown()))
	out := &v2.ProposalAccepted{
		ExecId: p.ExecId, ProposalId: p.ProposalId, ExecEpoch: p.ExecEpoch, StateRev: p.StateRev, ConsumedSeq: p.ConsumedSeq,
		EffectIds: slices.Clone(p.EffectIds), ProposalSha256: p.ProposalSha256, ControlKind: p.ControlKind,
		WaitEffectIds: slices.Clone(p.WaitEffectIds), ResumeAt: proto.CloneOf(p.ResumeAt), FailureCode: p.FailureCode,
	}
	out.ProtoReflect().SetUnknown(slices.Clone(p.ProtoReflect().GetUnknown()))
	fact.Payload = &v2.Event_ProposalAccepted{ProposalAccepted: out}
	return fact
}

func projectExecutionFact(e *v2.Event) *v2.Event {
	fact := cloneExecutionFact(e)
	if envelope := fact.GetEnvelope(); envelope != nil {
		envelope.Mandatory = slices.DeleteFunc(envelope.Mandatory, func(c *v2.MandatoryConstraint) bool {
			return c.GetKind() == session.EffectDisclosuresConstraint || c.GetKind() == session.InheritedDisclosureConstraint
		})
	}
	if m := fact.GetSummaryCheckpointRecorded().GetSummary(); m != nil {
		// 事件序列可重放；摘要引用须从实时检查过有效性的 ValidSummaries 获取。
		m.SummaryRef, m.SourceDependencies = "", nil
	}
	return fact
}

// cachedFacts 只复用同一会话的完整连续区间，局部缓存缺页时重新读取权威日志。
func cachedFacts(st *session.State, sid string, after, through uint64) ([]*v2.Event, bool) {
	if st == nil || st.SessionID != sid {
		return nil, false
	}
	rows, ok := st.CachedEventsRange(after, through)
	if !ok || uint64(len(rows)) != through-after {
		return nil, false
	}
	for _, e := range rows {
		after++
		if e.GetSessionId() != sid || e.GetSeq() != after {
			return nil, false
		}
	}
	return rows, true
}

func executionFactsFromState(ctx context.Context, log eventlog.Log, st *session.State, sid string, after, through uint64) ([]*v2.Event, error) {
	if cached, ok := cachedFacts(st, sid, after, through); ok {
		if len(cached) == 0 {
			return nil, nil
		}
		facts := make([]*v2.Event, len(cached))
		for i, e := range cached {
			facts[i] = projectExecutionFact(e)
		}
		return facts, nil
	}
	return executionFacts(ctx, log, sid, after, through)
}

func executionFacts(ctx context.Context, log eventlog.Log, sid string, after, through uint64) ([]*v2.Event, error) {
	var facts []*v2.Event
	err := walkFacts(ctx, log, sid, after, through, func(page []*v2.Event) {
		facts = slices.Grow(facts, len(page))
		for _, e := range page {
			facts = append(facts, projectExecutionFact(e))
		}
	})
	if err != nil {
		return nil, err
	}
	return facts, nil
}

// walkFacts 按固定水位分页读取并核对完整性。所有页面通过后才能发布结果。
func walkFacts(ctx context.Context, log eventlog.Log, sid string, after, through uint64, visit func([]*v2.Event)) error {
	for after < through {
		page, err := log.Read(ctx, sid, after, int(min(through-after, 512)))
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return session.ErrGone
		}
		for _, e := range page {
			if e.GetSeq() != after+1 || e.GetSeq() > through || e.GetSessionId() != sid {
				return fmt.Errorf("execution facts: invalid sequence at %d", after)
			}
			after = e.GetSeq()
		}
		visit(page)
	}
	return nil
}

// Conversation 按需读取通话历史。指定执行时仅收集该执行的已交付回复。
// 返回的是只读事实，调用方还须按照目的端的最小披露范围构造视图。
func (s *Service) Conversation(ctx context.Context, st *session.State, execID string) ([]*v2.Event, error) {
	if s == nil || s.Store == nil || s.Store.Log == nil {
		return nil, ErrExecutionConfiguration
	}
	if st == nil || st.SessionID == "" || !hasSessionAccess(ctx, st) {
		return nil, ErrNotFound
	}
	var after uint64
	if execID != "" {
		exec := st.Executions.Get(execID)
		if exec == nil {
			return nil, ErrNotFound
		}
		if st.SupersededExecs[execID] {
			return nil, ErrConflict
		}
		if exec.StartSeq > st.Seq {
			return nil, ErrConflict
		}
		if exec.StartSeq != 0 {
			after = exec.StartSeq - 1
		}
	}
	var facts []*v2.Event
	collect := func(page []*v2.Event) {
		for _, e := range page {
			if st.EventSuperseded(e) {
				continue
			}
			if execID != "" {
				if e.GetOutputDelivered().GetExecId() == execID {
					facts = append(facts, e)
				}
				continue
			}
			if e.GetInputAccepted() != nil || e.GetOutputDelivered() != nil || e.GetCallTranscript() != nil || e.GetStreamEvidenceRecorded().GetEvidenceVersion() >= 1 {
				facts = append(facts, e)
			}
		}
	}
	if page, ok := cachedFacts(st, st.SessionID, after, st.Seq); ok {
		collect(page)
	} else if err := walkFacts(ctx, s.Store.Log, st.SessionID, after, st.Seq, collect); err != nil {
		return nil, gone(st.SessionID, err)
	}
	if err := s.checkLiveHead(ctx, st); err != nil {
		return nil, gone(st.SessionID, err)
	}
	return facts, nil
}

// 仅在完整日志通过序号校验后标记重答区间，不能把缺页解释为重答。
// executionFacts 已经复制出私有切片，筛除旧事实不影响持久历史。
func filterSupersededFacts(st *session.State, facts []*v2.Event) ([]*v2.Event, []*v2.SupersededFactRange) {
	if len(st.SupersededExecs) == 0 {
		return facts, nil
	}
	var hidden []*v2.SupersededFactRange
	visible := slices.DeleteFunc(facts, func(e *v2.Event) bool {
		if !st.EventSuperseded(e) {
			return false
		}
		if n := len(hidden); n != 0 && hidden[n-1].ThroughSeq == e.Seq-1 {
			hidden[n-1].ThroughSeq = e.Seq
		} else {
			hidden = append(hidden, &v2.SupersededFactRange{FromSeq: e.Seq, ThroughSeq: e.Seq})
		}
		return true
	})
	return visible, hidden
}

func activeFactLabels(st *session.State, facts []*v2.Event) ([]string, error) {
	// 这里只输出标签，避免重复复制和排序已由会话投影维护的来源、约束与同意记录。
	labels := st.SessionTaintContext().AppendLabels(nil)
	for _, fact := range facts {
		if envelope := fact.GetEnvelope(); envelope != nil {
			labels = session.TaintFromEnvelope(envelope).AppendLabels(labels)
		}
	}
	return policy.NormalizeLabels(slices.Compact(labels))
}

func checkCommitBarrier(ctx context.Context, log eventlog.Log, st *session.State, exec *session.Execution, p *v2.Proposal) (*v2.SubmitProposalResponse, error) {
	barrier := p.GetBarrier()
	// 终结和等待需要稳定的日志上界。首版保守地对所有效果应用控制屏障。
	allFacts := barrier == v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS ||
		p.GetControl().GetKind() != v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE
	controls := barrier == v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS || len(p.GetIntents()) != 0
	if p.GetConsumedSeq() == st.Seq || (!allFacts && !controls) {
		return nil, nil
	}
	facts, err := executionFactsFromState(ctx, log, st, st.SessionID, p.GetConsumedSeq(), st.Seq)
	if err != nil {
		return nil, err
	}
	// 冲突依据完整日志判定。返回给执行的事实必须与重新决策的可见范围一致。
	if !allFacts && !slices.ContainsFunc(facts, isExecutionControlFact) {
		return nil, nil
	}
	visible, hidden := filterSupersededFacts(st, facts)
	return &v2.SubmitProposalResponse{
		Status: v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT, RejectionCode: "unconsumed_facts",
		FactsThrough: st.Seq, StateRev: exec.StateRev, NewFacts: visible, SupersededFacts: hidden,
	}, ErrConflict
}

func isExecutionControlFact(e *v2.Event) bool {
	switch e.GetPayload().(type) {
	case *v2.Event_InputAccepted, *v2.Event_ExecutionInterrupted, *v2.Event_SessionClosed,
		*v2.Event_EffectCancelRequested, *v2.Event_InteractionResponded, *v2.Event_ApprovalDecided,
		*v2.Event_TargetSwitched, *v2.Event_ScheduleCancelled,
		*v2.Event_SummaryCheckpointInvalidated:
		return true
	default:
		return false
	}
}
