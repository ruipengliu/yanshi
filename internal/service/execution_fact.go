package service

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/eventlog"
	"yanshi/internal/policy"
	"yanshi/internal/session"
)

// 日志页可能被并发读取。直接构造不含恢复状态的事实，避免先复制整份快照再丢弃。
// 未知字段沿用 proto.Clone 的保留语义，新增可见字段时同步下列投影。
func cloneExecutionFact(e *v1.Event) *v1.Event {
	p, m := e.GetProposalAccepted(), e.GetAssistantMessage()
	if p == nil && len(m.GetLoopState()) == 0 && m.GetLoopStateVersion() == "" {
		return proto.CloneOf(e)
	}
	fact := &v1.Event{
		Id: e.Id, SessionId: e.SessionId, Seq: e.Seq,
		Time: proto.CloneOf(e.Time), Envelope: proto.CloneOf(e.Envelope),
	}
	fact.ProtoReflect().SetUnknown(slices.Clone(e.ProtoReflect().GetUnknown()))
	if p != nil {
		out := &v1.ProposalAccepted{
			ExecId: p.ExecId, ProposalId: p.ProposalId, ExecEpoch: p.ExecEpoch, StateRev: p.StateRev, ConsumedSeq: p.ConsumedSeq,
			EffectIds: slices.Clone(p.EffectIds), ProposalSha256: p.ProposalSha256, ControlKind: p.ControlKind,
			WaitEffectIds: slices.Clone(p.WaitEffectIds), ResumeAt: proto.CloneOf(p.ResumeAt), FailureCode: p.FailureCode,
		}
		out.ProtoReflect().SetUnknown(slices.Clone(p.ProtoReflect().GetUnknown()))
		fact.Payload = &v1.Event_ProposalAccepted{ProposalAccepted: out}
	} else {
		out := &v1.AssistantMessage{
			RunId: m.RunId, Attempt: m.Attempt, Content: m.Content, ToolCalls: m.ToolCalls, Model: m.Model, Usage: m.Usage,
			Reasoning: m.Reasoning, DurationMs: m.DurationMs, FirstTokenMs: m.FirstTokenMs,
			FinishReason: m.FinishReason, SourceConsumedSeq: m.SourceConsumedSeq,
		}
		out.ProtoReflect().SetUnknown(m.ProtoReflect().GetUnknown())
		fact.Payload = &v1.Event_AssistantMessage{AssistantMessage: proto.CloneOf(out)}
	}
	return fact
}

func executionFacts(ctx context.Context, log eventlog.Log, sid string, after, through uint64) ([]*v1.Event, error) {
	var facts []*v1.Event
	for after < through {
		page, err := log.Read(ctx, sid, after, int(min(through-after, 512)))
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return nil, session.ErrGone
		}
		facts = slices.Grow(facts, len(page))
		for _, e := range page {
			if e.GetSeq() != after+1 || e.GetSeq() > through || e.GetSessionId() != sid {
				return nil, fmt.Errorf("execution facts: invalid sequence at %d", after)
			}
			after = e.GetSeq()
			fact := cloneExecutionFact(e)
			if envelope := fact.GetEnvelope(); envelope != nil {
				envelope.Mandatory = slices.DeleteFunc(envelope.Mandatory, func(c *v1.MandatoryConstraint) bool {
					return c.GetKind() == session.EffectDisclosuresConstraint || c.GetKind() == session.InheritedDisclosureConstraint
				})
			}
			if m := fact.GetSummaryCheckpointRecorded().GetSummary(); m != nil {
				// 事件序列可重放；摘要引用须从实时检查过有效性的 ValidSummaries 获取。
				m.SummaryRef, m.SourceDependencies = "", nil
			}
			if a := fact.GetAttemptStarted(); a != nil {
				a.LiveEndpoint = ""
			}
			facts = append(facts, fact)
		}
	}
	return facts, nil
}

// 仅在完整日志通过序号校验后标记重答区间，不能把缺页解释为重答。
// executionFacts 已经复制出私有切片，筛除旧事实不影响持久历史。
func filterSupersededFacts(st *session.State, facts []*v1.Event) ([]*v1.Event, []*v1.SupersededFactRange) {
	if len(st.SupersededRuns) == 0 {
		return facts, nil
	}
	var hidden []*v1.SupersededFactRange
	visible := slices.DeleteFunc(facts, func(e *v1.Event) bool {
		if !st.EventSuperseded(e) {
			return false
		}
		if n := len(hidden); n != 0 && hidden[n-1].ThroughSeq == e.Seq-1 {
			hidden[n-1].ThroughSeq = e.Seq
		} else {
			hidden = append(hidden, &v1.SupersededFactRange{FromSeq: e.Seq, ThroughSeq: e.Seq})
		}
		return true
	})
	return visible, hidden
}

func activeFactLabels(st *session.State, facts []*v1.Event) ([]string, error) {
	var taint policy.TaintAccumulator
	taint.Add(st.SessionTaintContext())
	for _, fact := range facts {
		if envelope := fact.GetEnvelope(); envelope != nil {
			taint.Add(session.TaintFromEnvelope(envelope))
		}
	}
	return policy.NormalizeLabels(taint.Take().Labels)
}

func checkCommitBarrier(ctx context.Context, log eventlog.Log, st *session.State, exec *session.Execution, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
	barrier := p.GetBarrier()
	// 终结和等待需要稳定的日志上界。首版保守地对所有效果应用控制屏障。
	allFacts := barrier == v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS ||
		p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE
	controls := barrier == v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS || len(p.GetIntents()) != 0
	if p.GetConsumedSeq() == st.Seq || (!allFacts && !controls) {
		return nil, nil
	}
	facts, err := executionFacts(ctx, log, st.SessionID, p.GetConsumedSeq(), st.Seq)
	if err != nil {
		return nil, err
	}
	// 冲突依据完整日志判定。返回给执行的事实必须与重新决策的可见范围一致。
	if !allFacts && !slices.ContainsFunc(facts, isExecutionControlFact) {
		return nil, nil
	}
	visible, hidden := filterSupersededFacts(st, facts)
	return &v1.SubmitProposalResponse{
		Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT, RejectionCode: "unconsumed_facts",
		FactsThrough: st.Seq, StateRev: exec.StateRev, NewFacts: visible, SupersededFacts: hidden,
	}, ErrConflict
}

func isExecutionControlFact(e *v1.Event) bool {
	switch e.GetPayload().(type) {
	case *v1.Event_RunRequested, *v1.Event_Steered, *v1.Event_RunInterrupted, *v1.Event_SessionClosed,
		*v1.Event_EffectCancelRequested, *v1.Event_InteractionResponded, *v1.Event_ApprovalDecided,
		*v1.Event_AgentSwitched, *v1.Event_ScheduleCancelled, *v1.Event_BackgroundCancelled,
		*v1.Event_SummaryCheckpointInvalidated:
		return true
	default:
		return false
	}
}
