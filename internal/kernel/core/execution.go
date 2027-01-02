package core

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// MaxExactSnapshotBytes 是随事件提交的精确恢复状态上限。
const MaxExactSnapshotBytes = v1.MaxExactSnapshotBytes

type ExecutionStatus string

const (
	ExecutionRunning     ExecutionStatus = "running"
	ExecutionWaiting     ExecutionStatus = "waiting"
	ExecutionDone        ExecutionStatus = "done"
	ExecutionFailed      ExecutionStatus = "failed"
	ExecutionInterrupted ExecutionStatus = "interrupted"
	ExecutionClosed      ExecutionStatus = "closed"
)

// Terminal 报告执行是否处于终态。
func (s ExecutionStatus) Terminal() bool {
	switch s {
	case ExecutionDone, ExecutionFailed, ExecutionInterrupted, ExecutionClosed:
		return true
	}
	return false
}

// Execution 是 Session 内唯一的一等执行状态机，统一承接租约 Fencing、快照与效果跟踪。
type Execution struct {
	ExecID, RootExecID, ParentExecID, BizVersion string
	ExecEpoch                                    uint64
	StateRev                                     uint64
	ConsumedSeq                                  uint64
	StartSeq                                     uint64
	ExactSnapshot                                []byte
	ExactSnapshotRef                             string
	BizStateVersion                              string
	Active                                       bool
	Status                                       ExecutionStatus
	ControlKind                                  v1.ExecutionControlKind
	WaitEffectIDs                                []string
	EffectIDs                                    []string
	ResumeAt                                     time.Time
	FailureCode                                  string
	CallBudget                                   *v1.ExecutionCallBudget
	RequestedAt                                  time.Time
	WorkerID                                     string
	SuspendReason                                string
	SuspendedUntil                               time.Time
	// Resume 表示用户刚做出审批或交互回应，下一次状态推进前应优先于普通后台任务被认领。
	Resume bool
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
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_UNSPECIFIED, v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE:
		if e.SuspendedUntil.IsZero() {
			return false, time.Time{}
		}
		if now.Before(e.SuspendedUntil) {
			return false, e.SuspendedUntil
		}
		return true, time.Time{}
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER:
		target := e.ResumeAt
		if !e.SuspendedUntil.IsZero() && e.SuspendedUntil.After(target) {
			target = e.SuspendedUntil
		}
		if target.IsZero() {
			return false, time.Time{}
		}
		if now.Before(target) {
			return false, target
		}
		return true, time.Time{}
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS:
		if !e.SuspendedUntil.IsZero() && now.Before(e.SuspendedUntil) {
			return false, e.SuspendedUntil
		}
		if st == nil || len(e.WaitEffectIDs) == 0 {
			return false, time.Time{}
		}
		for _, id := range e.WaitEffectIDs {
			effect, ok := st.EffectStates.Lookup(id)
			if !ok {
				return false, time.Time{}
			}
			switch effect.OutcomeKnowledge {
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
				v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
			default:
				return false, time.Time{}
			}
		}
		return true, time.Time{}
	}
	return false, time.Time{}
}

type EffectTrack struct {
	ownerID           string // 由提案或快照执行表派生，不依赖回执信封。
	disclosureSeq     uint64 // 原始提案的位置，已结算后按需核对日志
	Dispatched        bool
	disclosure        []byte
	Approval          *v1.ApprovalRequested
	Decision          *v1.ApprovalDecided
	OutcomeKnowledge  v1.OutcomeKnowledge
	CancelDisposition v1.CancelDisposition
	OutcomeSeq        uint64
}

var pendingEffect = EffectTrack{
	OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING,
	CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
}

func validateCallBudget(b *v1.ExecutionCallBudget) error {
	if b != nil && (b.Version != 1 || b.GetLimit() < 0) {
		return errors.New("invalid execution call budget")
	}
	return nil
}

func (s *State) applyExecution(e *v1.Event) error {
	switch p := e.GetPayload().(type) {
	case *v1.Event_ExecutionStarted:
		m := p.ExecutionStarted
		id := m.GetExecId()
		if id == "" || m.GetBizVersion() == "" || m.GetExecEpoch() == 0 {
			return errors.New("ExecutionStarted requires exec_id, biz_version and a positive exec_epoch")
		}
		if m.GetStartSeq() > s.Seq+1 {
			return fmt.Errorf("ExecutionStarted start_seq %d exceeds current seq %d", m.GetStartSeq(), s.Seq)
		}
		root := m.GetRootExecId()
		if root == "" {
			root = id
		}
		if err := validateCallBudget(m.CallBudget); err != nil {
			return err
		}
		next := Execution{
			CallBudget:   proto.CloneOf(m.CallBudget),
			ExecID:       id,
			RootExecID:   root,
			ParentExecID: m.GetParentExecId(),
			BizVersion:   m.GetBizVersion(),
			StartSeq:     m.GetStartSeq(),
			Active:       true,
			Status:       ExecutionRunning,
			RequestedAt:  fromTS(e.GetTime()),
			WorkerID:     m.GetWorkerId(),
		}
		if next.StartSeq > 0 {
			next.ConsumedSeq = next.StartSeq - 1
		}
		if prior := s.Executions.Get(id); prior != nil {
			if !prior.Active && prior.ExecEpoch > 0 {
				return fmt.Errorf("ExecutionStarted cannot revive inactive execution %s", id)
			}
			if prior.ExecEpoch > 0 && (m.GetExecEpoch() <= prior.ExecEpoch || m.GetBizVersion() != prior.BizVersion) {
				return fmt.Errorf("ExecutionStarted has stale epoch or changed biz_version for %s", id)
			}
			if prior.CallBudget != nil && m.CallBudget != nil && !proto.Equal(m.CallBudget, prior.CallBudget) {
				return fmt.Errorf("ExecutionStarted changed call budget for %s", id)
			}
			if prior.RootExecID != "" && m.GetRootExecId() != "" && root != prior.RootExecID {
				return fmt.Errorf("ExecutionStarted changed root_exec_id for %s", id)
			}
			if prior.StartSeq != 0 && m.GetStartSeq() != 0 && m.GetStartSeq() != prior.StartSeq {
				return fmt.Errorf("ExecutionStarted changed start_seq for %s", id)
			}
			next = *prior
			if next.BizVersion == "" {
				next.BizVersion = m.GetBizVersion()
			}
			if next.RootExecID == "" {
				next.RootExecID = root
			}
			if next.StartSeq == 0 && m.GetStartSeq() > 0 {
				next.StartSeq = m.GetStartSeq()
				next.ConsumedSeq = next.StartSeq - 1
			}
			if next.CallBudget == nil && m.CallBudget != nil {
				next.CallBudget = proto.CloneOf(m.CallBudget)
			}
			next.WorkerID = m.GetWorkerId()
			// 新代次结束 Worker 的主动挂起，提案声明的效果和定时等待仍须满足恢复条件。
			if next.Status == ExecutionWaiting && (next.ControlKind == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_UNSPECIFIED ||
				next.ControlKind == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE) {
				next.Status = ExecutionRunning
			}
			next.SuspendReason = ""
			next.SuspendedUntil = time.Time{}
			next.Resume = false
		}
		next.ExecEpoch = m.GetExecEpoch()
		s.setExecution(next)
	case *v1.Event_ExecutionSuspended:
		m := p.ExecutionSuspended
		exec := s.Executions.Get(m.GetExecId())
		if exec == nil || !exec.Active || (m.GetExecEpoch() != 0 && m.GetExecEpoch() != exec.ExecEpoch) {
			return errors.New("ExecutionSuspended requires an active execution with matching epoch")
		}
		next := *exec
		next.Status = ExecutionWaiting
		next.SuspendReason = m.GetReason()
		next.SuspendedUntil = fromTS(m.GetUntil())
		s.setExecution(next)
	case *v1.Event_ExecutionInterrupted:
		m := p.ExecutionInterrupted
		exec := s.Executions.Get(m.GetExecId())
		if exec == nil || (!exec.Active && (exec.Status != ExecutionDone || len(exec.PendingEffectIDs(s)) == 0)) {
			return errors.New("ExecutionInterrupted requires an active execution")
		}
		next := *exec
		next.Active = false
		next.Status = ExecutionInterrupted
		next.WaitEffectIDs = nil
		next.ResumeAt = time.Time{}
		next.Resume = false
		if next.ExecEpoch < ^uint64(0) {
			next.ExecEpoch++
		}
		next.trimSettled(s)
		s.setExecution(next)
	case *v1.Event_EffectDispatched:
		m := p.EffectDispatched
		id := m.GetEffectId()
		if id == "" || m.GetAdapterId() == "" || m.GetCapabilityVersion() == "" {
			return errors.New("EffectDispatched missing effect_id, adapter_id or capability_version")
		}
		inter, out, sched := m.GetInteraction(), m.GetOutput(), m.GetSchedule()
		if (m.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION) != (inter != nil) || (inter != nil && inter.GetExecId() == "") {
			return errors.New("EffectDispatched interaction disclosure requires kind and exec_id")
		}
		if (m.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT) != (out != nil) {
			return errors.New("EffectDispatched output disclosure requires kind")
		}
		if sched != nil {
			if m.GetKind() != v1.EffectKind_EFFECT_KIND_SCHEDULE {
				return errors.New("EffectDispatched schedule disclosure requires kind")
			}
			return s.applyScheduleCreated(e, id, sched)
		}
		if out != nil {
			if out.GetExecId() == "" || out.GetProposalId() == "" || len(out.GetParamsJson()) == 0 {
				return errors.New("EffectDispatched output missing exec_id, proposal_id or params_json")
			}
			if exec := s.Executions.Get(out.GetExecId()); exec == nil || (!exec.Active && exec.Status != ExecutionDone) {
				return fmt.Errorf("EffectDispatched output for inactive execution %q", out.GetExecId())
			}
		}
		track, ok := s.EffectStates.Lookup(id)
		if !ok {
			track = pendingEffect
		} else if track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return fmt.Errorf("EffectDispatched after cancellation for %s", id)
		}
		track.Dispatched = true
		s.setEffectTrack(id, track)
		if inter != nil {
			s.ContextFacts = append(s.ContextFacts, e)
		}
		if out != nil {
			s.recordOutput(e)
		}
	case *v1.Event_EffectCancelRequested:
		m := p.EffectCancelRequested
		id := m.GetEffectId()
		if m.GetKind() == v1.EffectKind_EFFECT_KIND_SCHEDULE {
			return s.applyScheduleCancelled(id, m.GetReason())
		}
		track, ok := s.EffectStates.Lookup(id)
		if id == "" || !ok {
			return fmt.Errorf("EffectCancelRequested references unknown effect %q", id)
		}
		isOutputBlock := m.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT
		if isOutputBlock {
			if m.GetExecId() == "" || m.GetReason() == "" || s.Executions.Get(m.GetExecId()) == nil {
				return fmt.Errorf("EffectCancelRequested output requires valid exec_id and reason")
			}
			if track.Dispatched {
				return fmt.Errorf("EffectCancelRequested output references already-dispatched effect %q", id)
			}
		}
		if track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return nil
		}
		if track.Dispatched {
			track.CancelDisposition = v1.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED
		} else {
			track = EffectTrack{
				ownerID:           track.ownerID,
				disclosureSeq:     track.disclosureSeq,
				disclosure:        track.disclosure,
				Decision:          track.Decision,
				OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH,
				OutcomeSeq:        e.GetSeq(),
			}
		}
		s.setEffectTrack(id, track)
		s.refreshEffectOwner(track.ownerID)
		if isOutputBlock {
			s.ContextFacts = append(s.ContextFacts, e)
		}
	case *v1.Event_EffectEvidenceRecorded:
		m := p.EffectEvidenceRecorded
		id := m.GetEffectId()
		if id == "" || m.GetFactId() == "" {
			return errors.New("EffectEvidenceRecorded missing effect_id or fact_id")
		}
		track := s.EffectStates.Get(id)
		if !track.Dispatched {
			return fmt.Errorf("EffectEvidenceRecorded references undispatched effect %s", id)
		}
		if m.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED {
			if m.GetOutcomeKnowledge() != track.OutcomeKnowledge {
				track.OutcomeSeq = e.GetSeq()
			}
			track.OutcomeKnowledge = m.GetOutcomeKnowledge()
		}
		if m.GetCancelDisposition() != v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
			track.CancelDisposition = m.GetCancelDisposition()
		}
		s.setEffectTrack(id, track)
		s.mergeCompactedDisclosure(e.GetEnvelope())
		s.refreshEffectOwner(track.ownerID)
		if m.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION {
			if a := s.Active(); a != nil {
				next := *a
				next.Resume = true
				s.setExecution(next)
			}
			s.ContextFacts = append(s.ContextFacts, e)
		}
	}
	return nil
}

func (s *State) nextExecution(m *v1.ProposalAccepted) (Execution, error) {
	id := m.GetExecId()
	exec := s.Executions.Get(id)
	postDoneFail := exec != nil && exec.Status == ExecutionDone && len(exec.UnhandledFailedEffects(s)) > 0 &&
		m.GetControlKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL
	if id == "" || m.GetProposalId() == "" || exec == nil || (!exec.Active && !postDoneFail) || m.GetExecEpoch() != exec.ExecEpoch {
		return Execution{}, errors.New("ProposalAccepted requires an active execution with matching exec_epoch and a proposal_id")
	}
	if m.GetStateRev() == 0 || m.GetStateRev() != exec.StateRev+1 ||
		m.GetConsumedSeq() < exec.ConsumedSeq || m.GetConsumedSeq() > s.Seq {
		return Execution{}, errors.New("ProposalAccepted has invalid state_rev or consumed_seq")
	}
	if len(m.GetExactSnapshot()) > MaxExactSnapshotBytes || (len(m.GetExactSnapshot()) > 0 && m.GetExactSnapshotArtifactRef() != "") {
		return Execution{}, errors.New("ProposalAccepted has invalid exact snapshot")
	}
	effects := make(map[string]bool, len(m.GetEffectIds()))
	for _, effectID := range m.GetEffectIds() {
		if _, exists := s.EffectStates.Lookup(effectID); effectID == "" || exists || effects[effectID] {
			return Execution{}, fmt.Errorf("ProposalAccepted has empty or duplicate effect %q", effectID)
		}
		effects[effectID] = true
	}
	next := *exec
	next.ControlKind = m.GetControlKind()
	next.Active, next.Status = true, ExecutionRunning
	next.Resume = false
	next.WaitEffectIDs, next.ResumeAt, next.FailureCode = nil, time.Time{}, ""
	switch next.ControlKind {
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_UNSPECIFIED, v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE:
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS:
		if len(m.GetWaitEffectIds()) == 0 {
			return Execution{}, errors.New("ProposalAccepted requires wait_effect_ids")
		}
		seen := make(map[string]bool, len(m.GetWaitEffectIds()))
		for _, wid := range m.GetWaitEffectIds() {
			_, exists := s.EffectStates.Lookup(wid)
			if wid == "" || seen[wid] || (!exists && !effects[wid]) {
				return Execution{}, fmt.Errorf("ProposalAccepted has invalid wait effect %q", wid)
			}
			seen[wid] = true
		}
		next.Status, next.WaitEffectIDs = ExecutionWaiting, m.GetWaitEffectIds()
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER:
		if at := m.GetResumeAt(); at.CheckValid() != nil || at.AsTime().IsZero() {
			return Execution{}, errors.New("ProposalAccepted requires valid resume_at")
		}
		next.Status, next.ResumeAt = ExecutionWaiting, m.GetResumeAt().AsTime()
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
		next.Active, next.Status = false, ExecutionDone
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
		next.Active, next.Status, next.FailureCode = false, ExecutionFailed, m.GetFailureCode()
	default:
		return Execution{}, fmt.Errorf("ProposalAccepted has unknown control_kind %d", next.ControlKind)
	}
	next.StateRev, next.ConsumedSeq = m.GetStateRev(), m.GetConsumedSeq()
	return next, nil
}

func (s *State) publishProposal(m *v1.ProposalAccepted, next Execution, disclosures map[string][]byte) {
	next.WaitEffectIDs = slices.Clone(next.WaitEffectIDs)
	next.ExactSnapshot, next.ExactSnapshotRef = slices.Clone(m.GetExactSnapshot()), m.GetExactSnapshotArtifactRef()
	next.BizStateVersion = m.GetBizStateVersion()
	if len(m.GetEffectIds()) > 0 {
		next.EffectIDs = append(slices.Clone(next.EffectIDs), m.GetEffectIds()...)
	}
	for _, effectID := range m.GetEffectIds() {
		track := pendingEffect
		track.ownerID = next.ExecID
		track.disclosure = disclosures[effectID]
		if len(track.disclosure) != 0 {
			track.disclosureSeq = s.Seq + 1
		}
		s.setEffectTrack(effectID, track)
	}
	next.trimSettled(s)
	s.setExecution(next)
}

func (tr EffectTrack) pending() bool {
	return tr.OutcomeKnowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING
}

func (tr EffectTrack) unhandledFailure(consumed uint64) bool {
	switch tr.OutcomeKnowledge {
	case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
		v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
		v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
		return tr.OutcomeSeq == 0 || tr.OutcomeSeq > consumed
	}
	return false
}

// PendingEffectIDs 返回本执行名下仍处于 pending 的效果 ID 列表。
func (e *Execution) PendingEffectIDs(st *State) []string {
	if e == nil || st == nil || len(e.EffectIDs) == 0 {
		return nil
	}
	var out []string
	for _, id := range e.EffectIDs {
		track, ok := st.EffectStates.Lookup(id)
		if !ok || track.pending() {
			out = append(out, id)
		}
	}
	return out
}

// UnhandledFailedEffects 返回本执行名下尚未来得及被决策器消费（OutcomeSeq > ConsumedSeq）的失败或未知效果 ID。
func (e *Execution) UnhandledFailedEffects(st *State) []string {
	if e == nil || st == nil || len(e.EffectIDs) == 0 {
		return nil
	}
	var out []string
	for _, id := range e.EffectIDs {
		if st.EffectStates.Get(id).unhandledFailure(e.ConsumedSeq) {
			out = append(out, id)
		}
	}
	return out
}

// UnhandledFailedEffectReason 返回未消费异常效果对应的精确失败码。
func (e *Execution) UnhandledFailedEffectReason(st *State) string {
	for _, id := range e.UnhandledFailedEffects(st) {
		if st.EffectStates.Get(id).OutcomeKnowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN {
			return "effect_outcome_unknown_after_done"
		}
	}
	return "effect_failed_after_done"
}

// EventSuperseded 报告事件 e 是否归属于已被 Redo 替代的旧 Execution。
func (s *State) EventSuperseded(e *v1.Event) bool {
	if s == nil || e == nil || len(s.SupersededExecs) == 0 {
		return false
	}
	execID := e.GetEnvelope().GetExecId()
	switch p := e.GetPayload().(type) {
	case *v1.Event_InputAccepted:
		execID = p.InputAccepted.GetExecId()
	case *v1.Event_ExecutionStarted:
		execID = p.ExecutionStarted.GetExecId()
	case *v1.Event_ProposalAccepted:
		execID = p.ProposalAccepted.GetExecId()
	case *v1.Event_ExecutionSuspended:
		execID = p.ExecutionSuspended.GetExecId()
	case *v1.Event_ExecutionInterrupted:
		execID = p.ExecutionInterrupted.GetExecId()
	case *v1.Event_ApprovalRequested:
		execID = p.ApprovalRequested.GetExecId()
	case *v1.Event_ApprovalDecided:
		execID = p.ApprovalDecided.GetExecId()
	case *v1.Event_EffectCancelRequested:
		if id := p.EffectCancelRequested.GetExecId(); id != "" {
			execID = id
		}
	case *v1.Event_EffectDispatched:
		if id := p.EffectDispatched.GetInteraction().GetExecId(); id != "" {
			execID = id
		} else if id := p.EffectDispatched.GetOutput().GetExecId(); id != "" {
			execID = id
		}
	}
	return execID != "" && s.SupersededExecs[execID]
}

func (e *Execution) trimSettled(s *State) {
	if e.Active {
		return
	}
	for _, id := range e.EffectIDs {
		switch s.EffectStates.Get(id).OutcomeKnowledge {
		case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:
		default:
			return
		}
	}
	e.ExactSnapshot = nil
	e.ExactSnapshotRef = ""
}

func (s *State) refreshEffectOwner(execID string) {
	if execID == "" {
		return
	}
	e := s.Executions.Get(execID)
	if e == nil || e.Active {
		return
	}
	if e.Status != ExecutionDone && len(e.ExactSnapshot) == 0 && e.ExactSnapshotRef == "" {
		return
	}
	next := *e
	next.trimSettled(s)
	s.setExecution(next)
}

// EffectOwner 以提案绑定的执行为准，独立派发的效果没有所属执行。
func (s *State) EffectOwner(id string) *Execution {
	if tr := s.EffectStates.items.Get(id); tr != nil && tr.ownerID != "" {
		return s.Executions.Get(tr.ownerID)
	}
	return nil
}
