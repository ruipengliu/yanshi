package session

import (
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
)

// SelectEnvelope 从事件应用前的合法投影选择纯 v2 出站信封；信封仅在整批校验通过后才可使用。
func SelectEnvelope(before *State, e *v2.Event) *outbox.Envelope {
	var kind outbox.Kind
	var execID, callID, proposalID, effectID, reason string
	switch p := e.GetPayload().(type) {
	case *v2.Event_ProposalAccepted:
		m := p.ProposalAccepted
		switch m.GetControlKind() {
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
			kind, execID = outbox.ExecutionCompleted, m.GetExecId()
		case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
			kind, execID = outbox.ExecutionFailed, m.GetExecId()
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
		EnvelopeID:    outbox.ID(before.SessionID, e.GetSeq(), kind),
		BusinessLine:  before.Created.GetBusinessLine(),
		EndUser:       before.Created.GetEndUser(),
		SessionID:     before.SessionID,
		Seq:           e.GetSeq(),
		Kind:          kind,
		ExecID:        execID,
		CallID:        callID,
		TargetID:      before.Target.GetTargetId(),
		TargetVersion: before.Target.GetVersion(),
		Reason:        reason,
		ProposalID:    proposalID,
		EffectID:      effectID,
	}
}

// prepareCommit 只预演一次。出站信封依赖每个事件应用前的状态，唤醒与提交使用最终投影。
func (s *State) prepareCommit(events ...*v2.Event) (*State, []outbox.Envelope, error) {
	var envelopes []outbox.Envelope
	next, err := s.preview(events, func(before *State, e *v2.Event) {
		if env := SelectEnvelope(before, e); env != nil {
			envelopes = append(envelopes, *env)
		}
	})
	if err != nil {
		return nil, nil, err
	}
	s.shareMaps()
	next.copyTaintCache(s)
	return next, envelopes, nil
}

// ReplayOutboxIDs 按与在线提交相同的信封规则重建前缀中的 Outbox ID。
func ReplayOutboxIDs(events []*v2.Event) ([]string, error) {
	_, envelopes, err := (&State{}).prepareCommit(events...)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(envelopes))
	for i, envelope := range envelopes {
		ids[i] = envelope.EnvelopeID
	}
	return ids, nil
}
