package session

import (
	"strings"
	"unicode/utf8"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/outbox"
)

// SelectEnvelope 从事件应用前的合法投影选择信封；调用方须先校验整批事件。
// 不读索引，不分配随机 ID，也不改变投影，使重放、快照恢复与冲突重试得到同一结果。
func SelectEnvelope(before *State, e *v1.Event) *outbox.Envelope {
	var kind outbox.Kind
	var runID, callID, proposalID, effectID, reason string
	switch p := e.GetPayload().(type) {
	case *v1.Event_RunCompleted:
		kind, runID = outbox.RunCompleted, p.RunCompleted.GetRunId()
	case *v1.Event_RunFailed:
		kind, runID = outbox.RunFailed, p.RunFailed.GetRunId()
	case *v1.Event_ToolCallStarted:
		m := p.ToolCallStarted
		r := before.Run(m.GetRunId())
		if r == nil {
			return nil
		}
		c := r.call(m.GetCallId())
		if c == nil || c.Started() || c.Call.GetCapability() != capname.AskUserCapability || m.GetNodeId() != capname.UserNodeID {
			return nil
		}
		kind, runID, callID = outbox.Question, m.GetRunId(), m.GetCallId()
	case *v1.Event_InteractionOpened:
		m := p.InteractionOpened
		exec := before.Executions[m.GetExecId()]
		if exec == nil || m.GetVersion() == 0 {
			return nil
		}
		kind, callID = outbox.InteractionPending, m.GetInteractionId()
		// 旧执行可绑定无法写入 Outbox 文本列的来源 Run，交互索引仍保存原值。
		if utf8.ValidString(exec.SourceRunID) && !strings.ContainsRune(exec.SourceRunID, 0) {
			runID = exec.SourceRunID
		}
	case *v1.Event_ApprovalRequested:
		kind, runID, callID = outbox.ApprovalRequested, p.ApprovalRequested.GetRunId(), p.ApprovalRequested.GetCallId()
	case *v1.Event_RunRequested:
		if b := BackgroundInput(p.RunRequested.GetInput()); b != nil {
			kind, callID = outbox.BackgroundSettled, b.GetCallId()
		}
	case *v1.Event_Steered:
		if b := BackgroundInput(p.Steered.GetInput()); b != nil {
			kind, callID = outbox.BackgroundSettled, b.GetCallId()
		}
	case *v1.Event_BackgroundCancelled:
		kind, callID = outbox.BackgroundSettled, p.BackgroundCancelled.GetCallId()
	case *v1.Event_SessionClosed:
		kind = outbox.SessionClosed
	case *v1.Event_EffectEvidenceRecorded:
		callID = p.EffectEvidenceRecorded.GetEffectId()
		if before.Closed != nil {
			kind = outbox.EffectReconciledAfterClose
		} else {
			switch p.EffectEvidenceRecorded.GetOutcomeKnowledge() {
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
				kind = outbox.EffectUnknown
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
				kind = outbox.EffectReconciled
			}
		}
	case *v1.Event_OutputDelivered:
		m := p.OutputDelivered
		kind = outbox.OutputDelivered
		runID, proposalID, effectID = m.GetRunId(), m.GetProposalId(), m.GetEffectId()
	case *v1.Event_OutputBlocked:
		m := p.OutputBlocked
		kind = outbox.OutputBlocked
		runID, proposalID, effectID, reason = m.GetRunId(), m.GetProposalId(), m.GetEffectId(), m.GetReason()
	}
	if kind == "" || before.Created == nil {
		return nil
	}
	if kind == outbox.BackgroundSettled {
		if b := before.Background[callID]; b != nil {
			runID = b.RunID
		}
	}
	return &outbox.Envelope{
		EnvelopeID:   outbox.ID(before.SessionID, e.GetSeq(), kind),
		BusinessLine: before.Created.GetBusinessLine(), EndUser: before.Created.GetEndUser(),
		SessionID: before.SessionID, Seq: e.GetSeq(), Kind: kind, RunID: runID, CallID: callID,
		Agent: before.Agent.GetName(), AgentVersion: before.Agent.GetVersion(),
		Reason: reason, ProposalID: proposalID, EffectID: effectID,
	}
}

func selectEnvelopes(st *State, events []*v1.Event) ([]outbox.Envelope, error) {
	before := st.Clone()
	var envelopes []outbox.Envelope
	for _, e := range events {
		if envelope := SelectEnvelope(before, e); envelope != nil {
			envelopes = append(envelopes, *envelope)
		}
		if err := before.Apply(e); err != nil {
			return nil, err
		}
	}
	return envelopes, nil
}

// ReplayOutboxIDs 按与在线提交相同的信封规则重建前缀中的 Outbox ID。
func ReplayOutboxIDs(events []*v1.Event) ([]string, error) {
	envelopes, err := selectEnvelopes(&State{}, events)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(envelopes))
	for i, envelope := range envelopes {
		ids[i] = envelope.EnvelopeID
	}
	return ids, nil
}
