package session

import (
	"fmt"
	"slices"

	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
)

// DelegatedInputID 是委托给子 Session 的任务的输入 ID（ADR-0031）。
func DelegatedInputID(effectID string) string { return "delegate_" + effectID }

// delegatedInput 报告 inputID 是否是本 Session 的委托任务。
func (s *State) delegatedInput(inputID string) bool {
	p := s.Created.GetParent()
	return p != nil && inputID != "" && inputID == DelegatedInputID(p.GetEffectId())
}

// MaxRecentInputs 限制投影诊断数据的体量。
const MaxRecentInputs = 64

// InputRef 记录一条带 ID 的输入摘要。
type InputRef struct {
	ID      string
	ExecID  string
	Steered bool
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
