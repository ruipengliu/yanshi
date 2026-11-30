package session

import (
	"errors"
	"fmt"
	"slices"
	"time"

	v1 "yanshi/gen/yanshi/v1"
)

// MaxExactSnapshotBytes 是随事件提交的精确恢复状态上限。
const MaxExactSnapshotBytes = 64 << 10

type ExecutionStatus string

const (
	ExecutionRunning ExecutionStatus = "running"
	ExecutionWaiting ExecutionStatus = "waiting"
	ExecutionDone    ExecutionStatus = "done"
	ExecutionFailed  ExecutionStatus = "failed"
	ExecutionClosed  ExecutionStatus = "closed"
)

// Execution 只保存继续执行所需的精确状态。投影用替换条目更新状态，副本可共享旧条目。
type Execution struct {
	ExecID, RootExecID, BizVersion string
	ExecEpoch                      uint64
	StateRev                       uint64
	ConsumedSeq                    uint64
	ExactSnapshot                  []byte
	ExactSnapshotRef               string
	BizStateVersion                string
	Active                         bool
	Status                         ExecutionStatus
	ControlKind                    v1.ExecutionControlKind
	WaitEffectIDs                  []string
	ResumeAt                       time.Time
	FailureCode                    string

	// SourceRunID 来自首次 ExecutionStarted；接管不能把来源重新绑定到另一 Run。
	SourceRunID string
}

// ReadyToResume 以持久效果证据或调用方提供的时钟判断执行是否可以恢复。
func (e *Execution) ReadyToResume(st *State, now time.Time) (ready bool, parkUntil time.Time) {
	if e == nil || !e.Active {
		return false, time.Time{}
	}
	if e.Status == ExecutionRunning {
		return true, time.Time{}
	}
	if e.Status != ExecutionWaiting {
		return false, time.Time{}
	}
	switch e.ControlKind {
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER:
		if now.Before(e.ResumeAt) {
			return false, e.ResumeAt
		}
		return !e.ResumeAt.IsZero(), time.Time{}
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS:
		if st == nil || len(e.WaitEffectIDs) == 0 {
			return false, time.Time{}
		}
		for _, id := range e.WaitEffectIDs {
			effect, ok := st.EffectStates[id]
			if !ok {
				return false, time.Time{}
			}
			switch effect.OutcomeKnowledge {
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
			default:
				return false, time.Time{}
			}
		}
		return true, time.Time{}
	}
	return false, time.Time{}
}

type EffectTrack struct {
	OutcomeKnowledge  v1.OutcomeKnowledge
	CancelDisposition v1.CancelDisposition
}

var pendingEffect = EffectTrack{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING, v1.CancelDisposition_CANCEL_DISPOSITION_NONE}

func (s *State) applyExecution(e *v1.Event) error {
	switch p := e.GetPayload().(type) {
	case *v1.Event_ExecutionStarted:
		m := p.ExecutionStarted
		id := m.GetExecId()
		if id == "" || m.GetBizVersion() == "" || m.GetExecEpoch() == 0 {
			return errors.New("ExecutionStarted requires exec_id, biz_version and a positive exec_epoch")
		}
		root := m.GetRootExecId()
		if root == "" {
			root = id
		}
		next := Execution{ExecID: id, RootExecID: root, BizVersion: m.GetBizVersion(), SourceRunID: m.GetRunId(), Active: true, Status: ExecutionRunning}
		if prior := s.Executions[id]; prior != nil {
			if !prior.Active {
				return fmt.Errorf("ExecutionStarted cannot revive inactive execution %s", id)
			}
			if m.GetExecEpoch() <= prior.ExecEpoch || m.GetBizVersion() != prior.BizVersion {
				return fmt.Errorf("ExecutionStarted has stale epoch or changed biz_version for %s", id)
			}
			if m.GetRootExecId() != "" && root != prior.RootExecID {
				return fmt.Errorf("ExecutionStarted changed root_exec_id for %s", id)
			}
			next = *prior
		}
		next.ExecEpoch = m.GetExecEpoch()
		s.setExecution(id, next)
	case *v1.Event_ProposalAccepted:
		return s.applyProposalAccepted(p.ProposalAccepted)
	case *v1.Event_EffectDispatched:
		m := p.EffectDispatched
		id := m.GetEffectId()
		if id == "" || m.GetAdapterId() == "" || m.GetCapabilityVersion() == "" {
			return errors.New("EffectDispatched missing effect_id, adapter_id or capability_version")
		}
		if track, ok := s.EffectStates[id]; !ok {
			s.setEffectTrack(id, pendingEffect)
		} else if track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return fmt.Errorf("EffectDispatched after cancellation for %s", id)
		}
		if s.DispatchedEffects == nil {
			s.DispatchedEffects = map[string]bool{}
		}
		s.DispatchedEffects[id] = true
	case *v1.Event_EffectCancelRequested:
		id := p.EffectCancelRequested.GetEffectId()
		track, ok := s.EffectStates[id]
		if id == "" || !ok {
			return fmt.Errorf("EffectCancelRequested references unknown effect %q", id)
		}
		if track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return nil
		}
		if s.DispatchedEffects[id] {
			track.CancelDisposition = v1.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED
		} else {
			track = EffectTrack{v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED, v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH}
		}
		s.setEffectTrack(id, track)
	case *v1.Event_EffectEvidenceRecorded:
		m := p.EffectEvidenceRecorded
		id := m.GetEffectId()
		if id == "" || m.GetFactId() == "" {
			return errors.New("EffectEvidenceRecorded missing effect_id or fact_id")
		}
		if !s.DispatchedEffects[id] {
			return fmt.Errorf("EffectEvidenceRecorded references undispatched effect %s", id)
		}
		track := s.EffectStates[id]
		if m.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED {
			track.OutcomeKnowledge = m.GetOutcomeKnowledge()
		}
		if m.GetCancelDisposition() != v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
			track.CancelDisposition = m.GetCancelDisposition()
		}
		s.setEffectTrack(id, track)
	}
	return nil
}

func (s *State) applyProposalAccepted(m *v1.ProposalAccepted) error {
	id := m.GetExecId()
	exec := s.Executions[id]
	if id == "" || m.GetProposalId() == "" || exec == nil || !exec.Active || m.GetExecEpoch() != exec.ExecEpoch {
		return errors.New("ProposalAccepted requires an active execution with matching exec_epoch and a proposal_id")
	}
	if m.GetStateRev() == 0 || m.GetStateRev() != exec.StateRev+1 ||
		m.GetConsumedSeq() < exec.ConsumedSeq || m.GetConsumedSeq() > s.Seq {
		return errors.New("ProposalAccepted has invalid state_rev or consumed_seq")
	}
	if len(m.GetExactSnapshot()) > MaxExactSnapshotBytes || (len(m.GetExactSnapshot()) > 0 && m.GetExactSnapshotArtifactRef() != "") {
		return errors.New("ProposalAccepted has invalid exact snapshot")
	}
	effects := make(map[string]bool, len(m.GetEffectIds()))
	for _, effectID := range m.GetEffectIds() {
		if _, exists := s.EffectStates[effectID]; effectID == "" || exists || effects[effectID] {
			return fmt.Errorf("ProposalAccepted has empty or duplicate effect %q", effectID)
		}
		effects[effectID] = true
	}
	next := *exec
	next.ControlKind = m.GetControlKind()
	next.Active, next.Status = true, ExecutionRunning
	next.WaitEffectIDs, next.ResumeAt, next.FailureCode = nil, time.Time{}, ""
	switch next.ControlKind {
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_UNSPECIFIED, v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE:
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS:
		if len(m.GetWaitEffectIds()) == 0 {
			return errors.New("ProposalAccepted requires wait_effect_ids")
		}
		seen := make(map[string]bool, len(m.GetWaitEffectIds()))
		for _, id := range m.GetWaitEffectIds() {
			_, exists := s.EffectStates[id]
			if id == "" || seen[id] || (!exists && !effects[id]) {
				return fmt.Errorf("ProposalAccepted has invalid wait effect %q", id)
			}
			seen[id] = true
		}
		next.Status, next.WaitEffectIDs = ExecutionWaiting, slices.Clone(m.GetWaitEffectIds())
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER:
		if at := m.GetResumeAt(); at.CheckValid() != nil || at.AsTime().IsZero() {
			return errors.New("ProposalAccepted requires valid resume_at")
		}
		next.Status, next.ResumeAt = ExecutionWaiting, m.GetResumeAt().AsTime()
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
		next.Active, next.Status = false, ExecutionDone
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
		next.Active, next.Status, next.FailureCode = false, ExecutionFailed, m.GetFailureCode()
	default:
		return fmt.Errorf("ProposalAccepted has unknown control_kind %d", next.ControlKind)
	}
	next.StateRev, next.ConsumedSeq = m.GetStateRev(), m.GetConsumedSeq()
	next.ExactSnapshot, next.ExactSnapshotRef = slices.Clone(m.GetExactSnapshot()), m.GetExactSnapshotArtifactRef()
	next.BizStateVersion = m.GetBizStateVersion()
	s.setExecution(id, next)
	for effectID := range effects {
		s.setEffectTrack(effectID, pendingEffect)
	}
	return nil
}

func (s *State) setExecution(id string, exec Execution) {
	if s.Executions == nil {
		s.Executions = map[string]*Execution{}
	}
	s.Executions[id] = &exec
}

func (s *State) setEffectTrack(id string, track EffectTrack) {
	if s.EffectStates == nil {
		s.EffectStates = map[string]EffectTrack{}
	}
	s.EffectStates[id] = track
}
