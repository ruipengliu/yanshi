package session

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func (s *State) checkNext(e *v2.Event) error {
	if e.GetSeq() != s.Seq+1 {
		return fmt.Errorf("seq gap: want %d", s.Seq+1)
	}
	if s.Created == nil {
		c := e.GetSessionCreated()
		if c == nil {
			return fmt.Errorf("first event must be SessionCreated, got %T", e.GetPayload())
		}
		if c.GetTarget().GetTargetId() == "" {
			return errors.New("SessionCreated requires target_id")
		}
		return nil
	}
	if e.GetSessionId() != s.SessionID {
		return fmt.Errorf("event belongs to session %q", e.GetSessionId())
	}
	// 关闭后仅允许 ScheduleSkipped 与符合条件的迟到 EffectEvidenceRecorded。
	if s.Closed != nil && e.GetScheduleSkipped() == nil && e.GetEffectEvidenceRecorded() == nil {
		return fmt.Errorf("session is closed")
	}
	if s.pendingSchedule != nil && e.GetInputAccepted() == nil {
		return fmt.Errorf("ScheduleFired must be followed by InputAccepted")
	}

	return nil
}

func (s *State) apply(e *v2.Event) error {
	if err := s.checkNext(e); err != nil {
		return err
	}
	if s.Created == nil {
		c := e.GetSessionCreated()
		s.SessionID, s.Created, s.Target, s.Seq = e.GetSessionId(), c, c.GetTarget(), e.GetSeq()
		s.CreatedEnvelope = e.GetEnvelope()
		if s.cachedTaint == nil {
			s.cachedTaint = new(atomic.Pointer[taintCache])
		}

		return nil
	}

	switch p := e.GetPayload().(type) {
	case *v2.Event_SessionCreated:
		return fmt.Errorf("duplicate SessionCreated")
	case *v2.Event_TargetSwitched:
		m := p.TargetSwitched
		if m.GetTo().GetTargetId() == "" {
			return errors.New("TargetSwitched requires destination target_id")
		}
		s.Target = m.GetTo()
	case *v2.Event_InputAccepted:
		if err := s.applyInputAccepted(e, p.InputAccepted); err != nil {
			return err
		}
	case *v2.Event_ProposalAccepted:
		next, disclosures, err := s.planProposal(e, p.ProposalAccepted)
		if err != nil {
			return err
		}
		s.publishProposal(p.ProposalAccepted, next, disclosures)
	case *v2.Event_ExecutionStarted, *v2.Event_ExecutionSuspended, *v2.Event_ExecutionInterrupted,
		*v2.Event_EffectDispatched, *v2.Event_EffectCancelRequested, *v2.Event_EffectEvidenceRecorded:
		if err := s.applyExecution(e); err != nil {
			return err
		}
		if d := e.GetEffectDispatched(); d != nil {
			s.dropReadyEffect(d.GetEffectId())
		} else if c := e.GetEffectCancelRequested(); c != nil {
			s.dropReadyEffect(c.GetEffectId())
		} else if ev := e.GetEffectEvidenceRecorded(); ev != nil {
			s.dropReadyEffect(ev.GetEffectId())
		}
	case *v2.Event_ApprovalRequested:
		m := p.ApprovalRequested
		track, ok := s.EffectStates.Lookup(m.GetEffectId())
		if m.GetEffectId() == "" || !ok || track.Approval != nil || track.Decision != nil ||
			track.Dispatched ||
			track.CancelDisposition != v2.CancelDisposition_CANCEL_DISPOSITION_NONE ||
			!m.GetDeadline().IsValid() {
			return fmt.Errorf("invalid effect approval request for %q", m.GetEffectId())
		}
		track.Approval = m
		s.setEffectTrack(m.GetEffectId(), track)
	case *v2.Event_ApprovalDecided:
		m := p.ApprovalDecided
		track, ok := s.EffectStates.Lookup(m.GetEffectId())
		if m.GetEffectId() == "" || !ok || track.Approval == nil ||
			track.Approval.GetExecId() != m.GetExecId() || track.Decision != nil {
			return fmt.Errorf("invalid effect approval decision for %q", m.GetEffectId())
		}
		track.Decision = m
		s.setEffectTrack(m.GetEffectId(), track)
		s.dropReadyEffect(m.GetEffectId())
		if a := s.Active(); a != nil && a.ExecID == m.GetExecId() {
			next := *a
			next.Resume = true
			s.setExecution(next)
		}
	case *v2.Event_OutputDelivered:
		m := p.OutputDelivered
		if m.GetExecId() == "" || m.GetProposalId() == "" || m.GetEffectId() == "" || len(m.GetParamsJson()) == 0 {
			return errors.New("OutputDelivered missing exec_id, proposal_id, effect_id or params_json")
		}
		exec := s.Executions.Get(m.GetExecId())
		if exec == nil || (!exec.Active && exec.Status != ExecutionDone) {
			return fmt.Errorf("OutputDelivered for inactive execution %q", m.GetExecId())
		}
		if !s.EffectStates.Get(m.GetEffectId()).Dispatched {
			return fmt.Errorf("OutputDelivered references undispatched effect %q", m.GetEffectId())
		}
		s.History = append(s.History, e)
	case *v2.Event_OutputBlocked:
		m := p.OutputBlocked
		if m.GetExecId() == "" || m.GetReason() == "" {
			return errors.New("OutputBlocked missing exec_id or reason")
		}
		if s.Executions.Get(m.GetExecId()) == nil {
			return fmt.Errorf("OutputBlocked for unknown execution %q", m.GetExecId())
		}
		if m.GetEffectId() != "" && s.EffectStates.Get(m.GetEffectId()).Dispatched {
			return fmt.Errorf("OutputBlocked references already-dispatched effect %q", m.GetEffectId())
		}
		s.History = append(s.History, e)
	case *v2.Event_SummaryCheckpointRecorded:
		if p.SummaryCheckpointRecorded.GetSummary().GetSummaryId() == "" {
			return errors.New("SummaryCheckpointRecorded missing summary_id")
		}
		s.noSummariesGen = 0
		s.tombstoneCleanGen = 0
	case *v2.Event_SummaryCheckpointInvalidated:
		if p.SummaryCheckpointInvalidated.GetSummaryId() == "" {
			return errors.New("SummaryCheckpointInvalidated missing summary_id")
		}
	case *v2.Event_InteractionOpened:
		if m := p.InteractionOpened; m.GetInteractionId() == "" || m.GetExecId() == "" {
			return errors.New("InteractionOpened missing interaction_id or exec_id")
		}
		s.History = append(s.History, e)
	case *v2.Event_InteractionResponded:
		if m := p.InteractionResponded; m.GetInteractionId() == "" || m.GetResponseId() == "" {
			return errors.New("InteractionResponded missing interaction_id or response_id")
		}
		if a := s.Active(); a != nil {
			next := *a
			next.Resume = true
			s.setExecution(next)
		}
		s.mergeCompactedDisclosure(e.GetEnvelope())
		s.History = append(s.History, e)
	case *v2.Event_StreamEvidenceRecorded:
		m := p.StreamEvidenceRecorded
		if err := checkStreamEvidence(m); err != nil {
			return err
		}
		if m.GetEvidenceVersion() >= 1 {
			s.History = append(s.History, e)
		}
	case *v2.Event_StreamToolRequested:
		if err := s.recordStreamToolRequest(e); err != nil {
			return err
		}
		s.History = append(s.History, e)
	case *v2.Event_StreamToolSettled:
		if err := s.applyStreamToolSettlement(e); err != nil {
			return err
		}
	case *v2.Event_ScheduleCreated, *v2.Event_ScheduleCancelled, *v2.Event_ScheduleFired, *v2.Event_ScheduleSkipped:
		s.ensureWritable(schedulesMap)
		if err := s.applySchedule(e); err != nil {
			return err
		}
	case *v2.Event_ArtifactCopied:
		if err := checkArtifactCopied(s.SessionID, p.ArtifactCopied); err != nil {
			return err
		}
	case *v2.Event_ContentModerated, *v2.Event_DecisionMade:
		// 仅审计事件，不改变投影状态。
	case *v2.Event_SessionClosed:
		if p.SessionClosed == nil {
			return errors.New("SessionClosed payload is missing")
		}
		// 关闭方须先中断活跃的 Execution、结束进行中的 Call（可与本事件同批提交）。
		if a := s.Active(); a != nil {
			return fmt.Errorf("session closed while execution %s is active", a.ExecID)
		}
		if s.ActiveCall != nil {
			return fmt.Errorf("session closed while call %s is active", s.ActiveCall.ID)
		}
		s.Closed = p.SessionClosed
		s.ClearReadyEffects()
	case *v2.Event_CallStarted:
		m := p.CallStarted
		if s.ActiveCall != nil {
			return fmt.Errorf("call %s started while call %s is active", m.GetCallId(), s.ActiveCall.ID)
		}
		if m.GetCallId() == "" {
			return fmt.Errorf("call started without an id")
		}
		s.ActiveCall = &ActiveCall{ID: m.GetCallId(), DeviceID: m.GetDeviceId(), StartedAt: fromTS(e.GetTime()), streamID: e.GetId()}
	case *v2.Event_CallTranscript:
		m := p.CallTranscript
		if err := s.checkCall(m.GetCallId()); err != nil {
			return err
		}
		if !slices.Contains(CallRoles, m.GetRole()) || m.GetText() == "" {
			return fmt.Errorf("invalid call transcript (role %q, %d bytes)", m.GetRole(), len(m.GetText()))
		}
		s.History = append(s.History, e)
	case *v2.Event_CallEnded:
		if err := s.checkCall(p.CallEnded.GetCallId()); err != nil {
			return err
		}
		s.ActiveCall = nil
		s.pendingCallTools = nil
		s.streamToolRequests = nil
	default:
		return fmt.Errorf("unknown event payload %T", e.GetPayload())
	}
	s.Seq = e.GetSeq()
	return nil
}

// planProposal 同时供只读校验与实际提交调用。所有检查在写入投影前完成。
func (s *State) planProposal(e *v2.Event, m *v2.ProposalAccepted) (Execution, map[string][]byte, error) {
	var disclosures map[string][]byte
	for _, c := range e.GetEnvelope().GetMandatory() {
		if c.GetKind() != EffectDisclosuresConstraint {
			continue
		}
		if c.GetVersion() != 1 || disclosures != nil || json.Unmarshal(c.GetValue(), &disclosures) != nil || len(disclosures) != len(m.GetEffectIds()) {
			return Execution{}, nil, fmt.Errorf("invalid effect disclosure evidence")
		}
		for _, id := range m.GetEffectIds() {
			if len(disclosures[id]) == 0 {
				return Execution{}, nil, fmt.Errorf("missing effect disclosure evidence")
			}
		}
	}

	next, err := s.nextExecution(m)
	return next, disclosures, err
}

func (s *State) applyInputAccepted(e *v2.Event, m *v2.InputAccepted) error {
	if m.GetExecId() == "" {
		return errors.New("InputAccepted requires exec_id")
	}
	if err := s.checkFromCall(m.GetFromCall()); err != nil {
		return err
	}
	if err := s.checkScheduleInput(e, m); err != nil {
		return err
	}
	if m.GetSteered() {
		exec := s.Executions.Get(m.GetExecId())
		if exec == nil || !exec.Active {
			return fmt.Errorf("steered InputAccepted requires active execution %q", m.GetExecId())
		}
	} else {
		if err := s.checkRedo(m); err != nil {
			return err
		}
		if s.Executions.Get(m.GetExecId()) != nil {
			return fmt.Errorf("duplicate execution id %q", m.GetExecId())
		}
		if m.GetRedoOf() != "" {
			s.supersede(m.GetRedoOf())
		}
		rootExecID := m.GetExecId()
		if s.Created.GetParent() != nil {
			rootExecID = ""
		}
		s.setExecution(Execution{
			ExecID:      m.GetExecId(),
			RootExecID:  rootExecID,
			StartSeq:    e.GetSeq(),
			ConsumedSeq: e.GetSeq() - 1,
			Active:      true,
			Status:      ExecutionRunning,
			RequestedAt: fromTS(e.GetTime()),
		})
	}
	if err := s.recordInput(InputRef{ID: m.GetInputId(), ExecID: m.GetExecId(), Steered: m.GetSteered()}); err != nil {
		return err
	}
	if s.delegatedInput(m.GetInputId()) {
		s.DelegatedExecID = m.GetExecId()
	}
	s.pendingSchedule = nil
	s.settleCallTool(e)
	s.History = append(s.History, e)
	return nil
}

func checkArtifactCopied(sessionID string, m *v2.ArtifactCopied) error {
	if m.GetEffectId() == "" || m.GetSourceSessionId() == "" || m.GetSourceArtifactId() == "" || m.GetArtifactId() == "" {
		return errors.New("ArtifactCopied missing required fields")
	}
	if m.GetSourceSessionId() == sessionID {
		return errors.New("ArtifactCopied source session matches destination")
	}
	ss, err1 := ids.SessionSlotOf(sessionID)
	as, err2 := ids.SlotOf(m.GetArtifactId())
	if err1 != nil || err2 != nil || ss != as {
		return errors.New("ArtifactCopied artifact is outside destination session slot")
	}
	return nil
}
