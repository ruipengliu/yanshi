package session

import (
	"fmt"
	"slices"

	"yanshi/internal/capability/capname"
)

// DelegatedInputID 是委托给子 Session 的任务的输入 ID（docs/design/m5-multi-agent.md §4）。
func DelegatedInputID(callID string) string { return "delegate_" + callID }

// delegatedInput 报告 inputID 是否是本 Session 的委托任务。
func (s *State) delegatedInput(inputID string) bool {
	p := s.Created.GetParent()
	return p != nil && inputID != "" && inputID == DelegatedInputID(p.GetCallId())
}

// MaxRecentInputs 限制投影诊断数据的体量。
const MaxRecentInputs = 64

// InputRef 记录一条带 ID 的输入摘要。
type InputRef struct {
	ID    string
	RunID string
	// Steered 表示并入了进行中的 Run；Answered 非空表示作为对该 ask_user 提问的回答。
	Steered  bool
	Answered string
}

// Input 返回 ID 为 id 的最近输入；普通提交的权威回执来自输入接受索引。
func (s *State) Input(id string) *InputRef {
	if id == "" {
		return nil
	}
	for i := range s.Inputs {
		if s.Inputs[i].ID == id {
			return &s.Inputs[i]
		}
	}
	return nil
}

// recordInput 保留带 ID 的近期输入，也能重放历史上已接受多次的同键输入。
func (s *State) recordInput(ref InputRef) error {
	if capname.IsScheduleInput(ref.ID) && s.pendingSchedule == nil {
		return fmt.Errorf("reserved schedule input_id")
	}
	if ref.ID == "" {
		return nil
	}
	s.Inputs = append(s.Inputs, ref)
	if n := len(s.Inputs); n > MaxRecentInputs {
		s.Inputs = slices.Clone(s.Inputs[n-MaxRecentInputs:])
	}
	return nil
}
