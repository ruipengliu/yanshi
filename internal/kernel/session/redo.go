package session

import (
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// RedoBlocker 判断指定 Execution 的重答资格，返回不含内容的原因类别。
func (s *State) RedoBlocker(execID string) string {
	if s.Closed != nil {
		return "session_closed"
	}
	exec := s.Executions.Get(execID)
	if exec == nil || execID == "" {
		return "not_found"
	}
	if exec.Status != ExecutionDone {
		return "not_completed"
	}
	if s.SupersededExecs[execID] {
		return "superseded"
	}
	if s.Created.GetParent() != nil {
		return "delegated_session"
	}
	// 只允许对已结算且无副作用效果的直接输入重答。
	if len(exec.EffectIDs) > 0 {
		return "has_effects"
	}
	return ""
}

func (s *State) checkRedo(m *v1.InputAccepted) error {
	if m.GetRedoOf() == "" {
		return nil
	}
	if reason := s.RedoBlocker(m.GetRedoOf()); reason != "" {
		return fmt.Errorf("redo: %s", reason)
	}
	if m.GetSchedule() != nil || m.GetFromCall() != "" || s.delegatedInput(m.GetInputId()) {
		return fmt.Errorf("redo: platform_input")
	}
	var want []*v1.ContentBlock
	for _, e := range s.ContextFacts {
		if in := e.GetInputAccepted(); in != nil && in.GetExecId() == m.GetRedoOf() && !in.GetSteered() {
			want = in.GetInput()
			break
		}
	}
	if want == nil || !slices.EqualFunc(m.GetInput(), want, func(a, b *v1.ContentBlock) bool { return proto.Equal(a, b) }) {
		return fmt.Errorf("redo: input_changed")
	}
	return nil
}

func (s *State) supersede(execID string) {
	if execID == "" {
		return
	}
	s.SupersededExecs = maps.Clone(s.SupersededExecs)
	if s.SupersededExecs == nil {
		s.SupersededExecs = map[string]bool{}
	}
	s.SupersededExecs[execID] = true
	if exec := s.Executions.Get(execID); exec != nil && exec.Active {
		closed := *exec
		closed.Active = false
		closed.Status = ExecutionClosed
		closed.WaitEffectIDs = nil
		closed.trimSettled(s)
		s.setExecution(closed)
	}
}
