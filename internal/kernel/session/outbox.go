package session

import (
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
)

// SelectEnvelope 从事件应用前的合法投影选择纯 v2 出站信封；调用方须先校验整批事件。
func SelectEnvelope(before *State, e *v2.Event) *outbox.Envelope {
	var kind outbox.Kind
	var execID, callID, proposalID, effectID, reason string
	switch p := e.GetPayload().(type) {
	case *v2.Event_ProposalAccepted:
		m := p.ProposalAccepted
		switch m.GetControlKind() {
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
			kind, execID = outbox.RunCompleted, m.GetExecId()
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
			kind, execID = outbox.RunFailed, m.GetExecId()
		}
	case *v2.Event_InteractionOpened:
		m := p.InteractionOpened
		if m.GetVersion() == 0 {
			return nil
		}
		kind, execID, callID = outbox.InteractionPending, m.GetExecId(), m.GetInteractionId()
	case *v2.Event_ApprovalRequested:
		m := p.ApprovalRequested
		kind, execID, callID = outbox.ApprovalRequested, m.GetExecId(), m.GetEffectId()
	case *v2.Event_SessionClosed:
		kind = outbox.SessionClosed
	case *v2.Event_EffectEvidenceRecorded:
		execID, callID = e.GetEnvelope().GetExecId(), p.EffectEvidenceRecorded.GetEffectId()
		if before.Closed != nil {
			kind = outbox.EffectReconciledAfterClose
		} else {
			switch p.EffectEvidenceRecorded.GetOutcomeKnowledge() {
			case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
				kind = outbox.EffectUnknown
			case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
				v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
				kind = outbox.EffectReconciled
			}
		}
	case *v2.Event_OutputDelivered:
		m := p.OutputDelivered
		kind = outbox.OutputDelivered
		execID, proposalID, effectID = m.GetExecId(), m.GetProposalId(), m.GetEffectId()
	case *v2.Event_OutputBlocked:
		m := p.OutputBlocked
		kind = outbox.OutputBlocked
		execID, proposalID, effectID, reason = m.GetExecId(), m.GetProposalId(), m.GetEffectId(), m.GetReason()
	}
	if kind == "" || before.Created == nil {
		return nil
	}
	return &outbox.Envelope{
		EnvelopeID:   outbox.ID(before.SessionID, e.GetSeq(), kind),
		BusinessLine: before.Created.GetBusinessLine(),
		EndUser:      before.Created.GetEndUser(),
		SessionID:    before.SessionID,
		Seq:          e.GetSeq(),
		Kind:         kind,
		RunID:        execID,
		CallID:       callID,
		Agent:        before.Target.GetTargetId(),
		AgentVersion: before.Target.GetVersion(),
		Reason:       reason,
		ProposalID:   proposalID,
		EffectID:     effectID,
	}
}

func selectEnvelopes(st *State, events []*v2.Event) ([]outbox.Envelope, error) {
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
func ReplayOutboxIDs(events []*v2.Event) ([]string, error) {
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
