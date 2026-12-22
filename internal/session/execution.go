package session

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// MaxExactSnapshotBytes 是随事件提交的精确恢复状态上限。
const MaxExactSnapshotBytes = 64 << 10

type ExecutionStatus string

const (
	ExecutionRunning     ExecutionStatus = "running"
	ExecutionWaiting     ExecutionStatus = "waiting"
	ExecutionDone        ExecutionStatus = "done"
	ExecutionFailed      ExecutionStatus = "failed"
	ExecutionInterrupted ExecutionStatus = "interrupted"
	ExecutionClosed      ExecutionStatus = "closed"
)

// Execution 只保存继续执行所需的精确状态。投影用替换条目更新状态，副本可共享旧条目。
type Execution struct {
	ExecID, RootExecID, BizVersion string
	ExecEpoch                      uint64
	StateRev                       uint64
	ConsumedSeq                    uint64
	StartSeq                       uint64
	ExactSnapshot                  []byte
	ExactSnapshotRef               string
	BizStateVersion                string
	Active                         bool
	Status                         ExecutionStatus
	ControlKind                    v1.ExecutionControlKind
	WaitEffectIDs                  []string
	EffectIDs                      []string
	ResumeAt                       time.Time
	FailureCode                    string

	// SourceRunID 来自首次 ExecutionStarted；接管不能把来源重新绑定到另一 Run。
	SourceRunID string
	CallBudget  *v1.ExecutionCallBudget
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
	Approval          *v1.ApprovalRequested
	Decision          *v1.ApprovalDecided
	OutcomeKnowledge  v1.OutcomeKnowledge
	CancelDisposition v1.CancelDisposition
	OutcomeSeq        uint64
}

var pendingEffect = EffectTrack{OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING, CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE}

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
		next := Execution{CallBudget: proto.CloneOf(m.CallBudget), ExecID: id, RootExecID: root, BizVersion: m.GetBizVersion(), SourceRunID: m.GetRunId(), StartSeq: m.GetStartSeq(), Active: true, Status: ExecutionRunning}
		if next.StartSeq > 0 {
			next.ConsumedSeq = next.StartSeq - 1
		}
		if prior := s.Executions[id]; prior != nil {
			if !prior.Active {
				return fmt.Errorf("ExecutionStarted cannot revive inactive execution %s", id)
			}
			if m.GetExecEpoch() <= prior.ExecEpoch || m.GetBizVersion() != prior.BizVersion {
				return fmt.Errorf("ExecutionStarted has stale epoch or changed biz_version for %s", id)
			}
			if m.CallBudget != nil && !proto.Equal(m.CallBudget, prior.CallBudget) {
				return fmt.Errorf("ExecutionStarted changed call budget for %s", id)
			}
			if m.GetRootExecId() != "" && root != prior.RootExecID {
				return fmt.Errorf("ExecutionStarted changed root_exec_id for %s", id)
			}
			if m.GetStartSeq() != 0 && m.GetStartSeq() != prior.StartSeq {
				return fmt.Errorf("ExecutionStarted changed start_seq for %s", id)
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
			track = EffectTrack{Decision: track.Decision,
				OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
				CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH,
				OutcomeSeq:        e.GetSeq(),
			}
		}
		s.setEffectTrack(id, track)
		s.trimEffectOwner(e.GetEnvelope().GetExecId(), id)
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
			if m.GetOutcomeKnowledge() != track.OutcomeKnowledge {
				track.OutcomeSeq = e.GetSeq()
			}
			track.OutcomeKnowledge = m.GetOutcomeKnowledge()
		}
		if m.GetCancelDisposition() != v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
			track.CancelDisposition = m.GetCancelDisposition()
		}
		s.setEffectTrack(id, track)
		s.trimEffectOwner(e.GetEnvelope().GetExecId(), id)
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
	next.ExactSnapshot, next.ExactSnapshotRef = m.GetExactSnapshot(), m.GetExactSnapshotArtifactRef()
	next.BizStateVersion = m.GetBizStateVersion()
	if len(m.GetEffectIds()) > 0 {
		next.EffectIDs = append(slices.Clone(exec.EffectIDs), m.GetEffectIds()...)
	}
	for effectID := range effects {
		s.setEffectTrack(effectID, pendingEffect)
	}
	next.trimSettled(s)
	next.ExactSnapshot = slices.Clone(next.ExactSnapshot)
	s.setExecution(id, next)
	return nil
}

// PendingEffectIDs 返回本执行名下仍处于 pending 的效果 ID 列表。
func (e *Execution) PendingEffectIDs(st *State) []string {
	if e == nil || st == nil || len(e.EffectIDs) == 0 {
		return nil
	}
	var out []string
	for _, id := range e.EffectIDs {
		track, ok := st.EffectStates[id]
		if !ok || track.OutcomeKnowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
			out = append(out, id)
		}
	}
	return out
}

// UnhandledFailedEffects 返回本执行名下尚未来得及被决策器消费（OutcomeSeq > ConsumedSeq）的失败或未知效果 ID。
// 已在 ConsumedSeq 及之前由决策器消费并显式选择 DONE 补偿的失败效果不在此列。
func (e *Execution) UnhandledFailedEffects(st *State) []string {
	if e == nil || st == nil || len(e.EffectIDs) == 0 {
		return nil
	}
	var out []string
	for _, id := range e.EffectIDs {
		track, ok := st.EffectStates[id]
		if !ok {
			continue
		}
		switch track.OutcomeKnowledge {
		case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
			v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
			if track.OutcomeSeq == 0 || track.OutcomeSeq > e.ConsumedSeq {
				out = append(out, id)
			}
		}
	}
	return out
}

// UnhandledFailedEffectReason 返回未消费异常效果对应的精确失败码。
func (e *Execution) UnhandledFailedEffectReason(st *State) string {
	for _, id := range e.UnhandledFailedEffects(st) {
		if st.EffectStates[id].OutcomeKnowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN {
			return "effect_outcome_unknown_after_done"
		}
	}
	return "effect_failed_after_done"
}

// RunExecutions 按 ExecID 顺序返回关联到指定 Run 的全部 Execution 投影。
func (s *State) RunExecutions(runID string) []*Execution {
	if s == nil || runID == "" || len(s.Executions) == 0 {
		return nil
	}
	var out []*Execution
	for _, exec := range s.Executions {
		if exec.SourceRunID == runID || exec.ExecID == runID {
			out = append(out, exec)
		}
	}
	slices.SortFunc(out, func(a, b *Execution) int {
		return cmp.Compare(strings.Compare(a.ExecID, b.ExecID), 0)
	})
	return out
}

// EventSuperseded 报告事件 e 是否归属于已被 Redo 替代的旧 Run 或旧 Execution。
func (s *State) EventSuperseded(e *v1.Event) bool {
	if s == nil || e == nil || len(s.SupersededRuns) == 0 {
		return false
	}
	var runID, execID string
	switch p := e.GetPayload().(type) {
	case *v1.Event_RunRequested:
		runID = p.RunRequested.GetRunId()
	case *v1.Event_Steered:
		runID = p.Steered.GetRunId()
	case *v1.Event_AttemptStarted:
		runID = p.AttemptStarted.GetRunId()
	case *v1.Event_AssistantMessage:
		runID = p.AssistantMessage.GetRunId()
	case *v1.Event_ToolCallStarted:
		runID = p.ToolCallStarted.GetRunId()
	case *v1.Event_ToolResult:
		runID = p.ToolResult.GetRunId()
	case *v1.Event_RunCompleted:
		runID = p.RunCompleted.GetRunId()
	case *v1.Event_RunFailed:
		runID = p.RunFailed.GetRunId()
	case *v1.Event_RunInterrupted:
		runID = p.RunInterrupted.GetRunId()
	case *v1.Event_RunSuspended:
		runID = p.RunSuspended.GetRunId()
	case *v1.Event_ApprovalRequested:
		runID = p.ApprovalRequested.GetRunId()
	case *v1.Event_ApprovalDecided:
		runID = p.ApprovalDecided.GetRunId()
	case *v1.Event_MemoryRecalled:
		runID = p.MemoryRecalled.GetRunId()
	case *v1.Event_ContentModerated:
		runID = p.ContentModerated.GetRunId()
	case *v1.Event_DecisionMade:
		runID = p.DecisionMade.GetRunId()
	case *v1.Event_OutputDelivered:
		runID = p.OutputDelivered.GetRunId()
	case *v1.Event_OutputBlocked:
		runID = p.OutputBlocked.GetRunId()
	case *v1.Event_ExecutionStarted:
		runID = p.ExecutionStarted.GetRunId()
		execID = p.ExecutionStarted.GetExecId()
	case *v1.Event_ProposalAccepted:
		execID = p.ProposalAccepted.GetExecId()
	case *v1.Event_InteractionOpened:
		execID = p.InteractionOpened.GetExecId()
	case *v1.Event_EffectDispatched, *v1.Event_EffectCancelRequested,
		*v1.Event_EffectEvidenceRecorded, *v1.Event_SummaryCheckpointRecorded,
		*v1.Event_InteractionResponded:
		execID = e.GetEnvelope().GetExecId()
	}
	if runID != "" && s.SupersededRuns[runID] {
		return true
	}
	if execID != "" {
		if s.SupersededRuns[execID] {
			return true
		}
		if exec := s.Executions[execID]; exec != nil && exec.SourceRunID != "" && s.SupersededRuns[exec.SourceRunID] {
			return true
		}
	}
	return false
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

func (s *State) closeRunExecutions(runID string, status ExecutionStatus, failureCode string) {
	for id, exec := range s.Executions {
		if !exec.Active || (exec.SourceRunID != runID && exec.ExecID != runID) {
			continue
		}
		closed := *exec
		closed.Active = false
		closed.Status = status
		if status == ExecutionFailed && closed.FailureCode == "" {
			closed.FailureCode = failureCode
		}
		if closed.ExecEpoch < ^uint64(0) {
			closed.ExecEpoch++
		}
		closed.WaitEffectIDs, closed.ResumeAt = nil, time.Time{}
		closed.trimSettled(s)
		s.Executions[id] = &closed
	}
}

// 只回收无需恢复的终态正文。未知与冲突仍可能需要对账，事件原件和效果索引始终保留。
func (e *Execution) trimSettled(s *State) {
	if e.Active {
		return
	}
	for _, id := range e.EffectIDs {
		switch s.EffectStates[id].OutcomeKnowledge {
		case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:
		default:
			return
		}
	}
	e.ExactSnapshot = nil
	e.ExactSnapshotRef = ""
}

func (s *State) trimEffectOwner(execID, id string) {
	if execID == "" {
		// 兼容没有执行信封的早期记录。
		for key, e := range s.Executions {
			if slices.Contains(e.EffectIDs, id) {
				execID = key
				break
			}
		}
	}
	e := s.Executions[execID]
	if e == nil || e.Active || len(e.ExactSnapshot) == 0 && e.ExactSnapshotRef == "" {
		return
	}
	next := *e
	next.trimSettled(s)
	s.setExecution(execID, next)
}
