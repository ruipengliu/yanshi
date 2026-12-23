// Package session 把 Session 的纯 yanshi.v2 Event 日志投影为单一 Execution 状态机。
//
// 投影是纯函数，并在投影过程中校验 ADR-0004、ADR-0073 与 ADR-0074 中定义的不变量：
// 任何违反状态机的事件都会使 Apply 返回错误。
package session

import (
	"fmt"
	"maps"
	"slices"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// State 是 Session 在某个 seq 处的纯 v2 投影。
type State struct {
	SessionID           string
	Seq                 uint64
	Created             *v2.SessionCreated
	CreatedEnvelope     *v2.EventEnvelope
	compactedDisclosure *v2.EventEnvelope
	// Target 是当前生效的执行目标（创建时取自 SessionCreated.target，切换时由 TargetSwitched 更新）。
	Target *v2.TargetRef
	// SupersededExecs 记录已被重答替代的历史 Execution ID；写时复制，副本间只读共享。
	SupersededExecs map[string]bool
	// History 是构成可信上下文、输出与通话事实的事件序列。
	History            []*v2.Event
	streamToolRequests map[streamToolRequestKey]struct{}
	pendingCallTools   map[string]*v2.Event
	// Closed 非 nil 表示 Session 已关闭；此后仅允许追加 ScheduleSkipped 与符合条件的迟到 EffectEvidenceRecorded（ADR-0074）。
	Closed *v2.SessionClosed
	// Inputs 是最近 MaxRecentInputs 条带 ID 的输入摘要。
	Inputs     []InputRef
	ActiveCall *ActiveCall
	// DelegatedExecID 是委托派生的子 Session 中主委托 Execution ID。
	DelegatedExecID   string
	Schedules         map[string]*Schedule
	Executions        map[string]*Execution
	DispatchedEffects map[string]bool
	EffectStates      map[string]EffectTrack
	EffectDisclosures map[string][]byte
	// pendingSchedule 仅在同批 ScheduleFired 与紧随其后的 InputAccepted 之间存在。
	pendingSchedule *v2.Event
}

// Reduce 从空状态依次应用 events。
func Reduce(events []*v2.Event) (*State, error) {
	s := &State{}
	for _, e := range events {
		if err := s.Apply(e); err != nil {
			return nil, err
		}
	}
	if s.pendingSchedule != nil {
		return nil, fmt.Errorf("unpaired ScheduleFired")
	}
	return s, nil
}

// Active 返回当前活跃的 Execution（按 ExecID 稳定排序取首个活跃项）；无活跃执行时返回 nil。
func (s *State) Active() *Execution {
	if s == nil || len(s.Executions) == 0 {
		return nil
	}
	var best *Execution
	for _, exec := range s.Executions {
		if !exec.Active {
			continue
		}
		if best == nil || exec.ExecID < best.ExecID {
			best = exec
		}
	}
	return best
}

// HasActiveInputExecution 报告是否存在由非 steered InputAccepted 启动且仍活跃的 Execution。
// 独立的无输入编排执行（例如理赔主流程）不应阻塞定时任务触发。
func (s *State) HasActiveInputExecution() bool {
	if s == nil {
		return false
	}
	for _, e := range s.History {
		if in := e.GetInputAccepted(); in != nil && !in.GetSteered() {
			if exec := s.Executions[in.GetExecId()]; exec != nil && exec.Active {
				return true
			}
		}
	}
	for _, ref := range s.Inputs {
		if !ref.Steered {
			if exec := s.Executions[ref.ExecID]; exec != nil && exec.Active {
				return true
			}
		}
	}
	return false
}

// ExecutionStatus 返回指定 execID 的投影条目。
func (s *State) ExecutionByID(execID string) *Execution {
	if s == nil {
		return nil
	}
	return s.Executions[execID]
}

// Clone 返回可独立修改的副本。不可变事件与只读 map 条目在副本间共享。
func (s *State) Clone() *State {
	cp := *s
	cp.History = slices.Clip(s.History)
	cp.Inputs = slices.Clone(s.Inputs)
	if s.ActiveCall != nil {
		c := *s.ActiveCall
		cp.ActiveCall = &c
	}
	cp.Schedules = maps.Clone(s.Schedules)
	cp.Executions = maps.Clone(s.Executions)
	cp.DispatchedEffects = maps.Clone(s.DispatchedEffects)
	cp.EffectStates = maps.Clone(s.EffectStates)
	cp.EffectDisclosures = cloneByteMap(s.EffectDisclosures)
	return &cp
}

func cloneByteMap(m map[string][]byte) map[string][]byte {
	if m == nil {
		return nil
	}
	out := make(map[string][]byte, len(m))
	for k, v := range m {
		out[k] = slices.Clone(v)
	}
	return out
}

// Check 校验 events 能否依次应用到 s 之后，不修改 s。
func (s *State) Check(events ...*v2.Event) error {
	_, err := s.after(events...)
	return err
}

func (s *State) after(events ...*v2.Event) (*State, error) {
	if s.pendingSchedule != nil {
		return nil, fmt.Errorf("cannot append after an unpaired ScheduleFired")
	}
	cp := s.Clone()
	for i, e := range events {
		if e.GetSeq() == 0 {
			e = withSeq(e, s.Seq+uint64(i)+1)
		}
		if err := cp.Apply(e); err != nil {
			return nil, err
		}
	}
	if cp.pendingSchedule != nil {
		return nil, fmt.Errorf("ScheduleFired requires InputAccepted in the same append")
	}
	return cp, nil
}

func withSeq(e *v2.Event, seq uint64) *v2.Event {
	return &v2.Event{
		Id: e.GetId(), SessionId: e.GetSessionId(), Seq: seq, Time: e.GetTime(),
		Envelope: e.GetEnvelope(), Payload: e.GetPayload(),
	}
}

// Apply 把一个事件应用到状态上；事件违反状态机时返回错误且状态不变。
func (s *State) Apply(e *v2.Event) error {
	if err := s.apply(e); err != nil {
		return fmt.Errorf("session %s seq %d: %w", e.GetSessionId(), e.GetSeq(), err)
	}
	return nil
}
