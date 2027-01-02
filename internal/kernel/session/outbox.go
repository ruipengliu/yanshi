package session

import (
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// SelectEnvelopes 从事件应用前的合法投影选择零个或多个出站信封；信封仅在整批校验通过后才可使用。
func SelectEnvelopes(before *State, e *v1.Event) []storage.OutboxEnvelope {
	if before.Created == nil {
		return nil
	}
	makeEnv := func(kind storage.OutboxKind, execID, proposalID, effectID, reason string) storage.OutboxEnvelope {
		return storage.OutboxEnvelope{
			EnvelopeID:    storage.OutboxID(before.SessionID, e.GetSeq(), kind),
			BusinessLine:  before.Created.GetBusinessLine(),
			EndUser:       before.Created.GetEndUser(),
			SessionID:     before.SessionID,
			Seq:           e.GetSeq(),
			Kind:          kind,
			ExecID:        execID,
			TargetID:      before.Target.GetTargetId(),
			TargetVersion: before.Target.GetVersion(),
			Reason:        reason,
			ProposalID:    proposalID,
			EffectID:      effectID,
		}
	}
	switch p := e.GetPayload().(type) {
	case *v1.Event_ProposalAccepted:
		m := p.ProposalAccepted
		switch m.GetControlKind() {
		case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
			return []storage.OutboxEnvelope{makeEnv(storage.OutboxExecutionCompleted, m.GetExecId(), "", "", "")}
		case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
			envs := []storage.OutboxEnvelope{makeEnv(storage.OutboxExecutionFailed, m.GetExecId(), "", "", "")}
			if m.GetFailureCode() == "barrier_exhausted" {
				envs = append(envs, makeEnv(storage.OutboxOutputBlocked, m.GetExecId(), "", "", "barrier_exhausted"))
			}
			return envs
		}
	case *v1.Event_EffectDispatched:
		m := p.EffectDispatched
		if inter := m.GetInteraction(); inter != nil && inter.GetVersion() != 0 {
			return []storage.OutboxEnvelope{makeEnv(storage.OutboxInteractionPending, inter.GetExecId(), "", m.GetEffectId(), "")}
		}
		if out := m.GetOutput(); out != nil {
			return []storage.OutboxEnvelope{makeEnv(storage.OutboxOutputDelivered, out.GetExecId(), out.GetProposalId(), m.GetEffectId(), "")}
		}
	case *v1.Event_EffectCancelRequested:
		m := p.EffectCancelRequested
		if m.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT && !before.EffectStates.Get(m.GetEffectId()).Dispatched {
			return []storage.OutboxEnvelope{makeEnv(storage.OutboxOutputBlocked, m.GetExecId(), m.GetProposalId(), m.GetEffectId(), m.GetReason())}
		}
	case *v1.Event_ApprovalRequested:
		m := p.ApprovalRequested
		return []storage.OutboxEnvelope{makeEnv(storage.OutboxApprovalRequested, m.GetExecId(), "", m.GetEffectId(), "")}
	case *v1.Event_SessionClosed:
		return []storage.OutboxEnvelope{makeEnv(storage.OutboxSessionClosed, "", "", "", "")}
	case *v1.Event_EffectEvidenceRecorded:
		execID, effectID := e.GetEnvelope().GetExecId(), p.EffectEvidenceRecorded.GetEffectId()
		if before.Closed != nil {
			return []storage.OutboxEnvelope{makeEnv(storage.OutboxEffectReconciledAfterClose, execID, "", effectID, "")}
		}
		switch p.EffectEvidenceRecorded.GetOutcomeKnowledge() {
		case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
			return []storage.OutboxEnvelope{makeEnv(storage.OutboxEffectUnknown, execID, "", effectID, "")}
		case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
			return []storage.OutboxEnvelope{makeEnv(storage.OutboxEffectReconciled, execID, "", effectID, "")}
		}
	}
	return nil
}

// prepareCommit 只预演一次。出站信封依赖每个事件应用前的状态，唤醒与提交使用最终投影。
func prepareCommit(s *State, events ...*v1.Event) (*State, []storage.OutboxEnvelope, error) {
	var envelopes []storage.OutboxEnvelope
	next, err := s.Preview(events, func(before *State, e *v1.Event) {
		envelopes = append(envelopes, SelectEnvelopes(before, e)...)
	})
	if err != nil {
		return nil, nil, err
	}
	return next, envelopes, nil
}

// ReplayOutboxIDs 按与在线提交相同的信封规则重建前缀中的 Outbox ID。
func ReplayOutboxIDs(events []*v1.Event) ([]string, error) {
	_, envelopes, err := prepareCommit(&State{}, events...)
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(envelopes))
	for i, envelope := range envelopes {
		ids[i] = envelope.EnvelopeID
	}
	return ids, nil
}
