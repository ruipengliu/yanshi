// Package session 把 Session 的纯 yanshi.v2 Event 日志投影为单一 Execution 状态机。
//
// 投影是纯函数，并在投影过程中校验以下不变量：
// 任何违反状态机的事件都会使 Apply 返回错误。
package session

import (
	"fmt"
	"maps"
	"slices"
	"sync/atomic"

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
	// Closed 非 nil 表示 Session 已关闭；此后仅允许追加 ScheduleSkipped 与符合条件的迟到 EffectEvidenceRecorded。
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
	// ownedMaps 仅记录运行期独占写权限，不属于快照。nil 与零均视作共享。
	ownedMaps *atomic.Uint32
	// cachedTaint 与 schedulesRev 仅用于运行期增量污点缓存，不属于快照。
	cachedTaint  *atomic.Pointer[taintCache]
	schedulesRev uint64
}

// Reduce 从空状态依次应用 events。
func Reduce(events []*v2.Event) (*State, error) {
	s := &State{cachedTaint: new(atomic.Pointer[taintCache])}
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

const (
	executionsMap uint32 = 1 << iota
	dispatchedMap
	effectStatesMap
	disclosuresMap
	schedulesMap
	streamToolsMap
)

// Clone 返回可独立 Apply 的副本。调用方只读访问投影表及其条目，包括披露字节。
// 同一只读投影可并发 Clone 和 Check；Apply 仍须独占对应的 State。
func (s *State) Clone() *State {
	s.shareMaps()
	cp := s.fork()
	cp.copyTaintCache(s)
	return cp
}

func (s *State) shareMaps() {
	if s.ownedMaps != nil {
		s.ownedMaps.Store(0)
	}
}

// copyTaintCache 让派生副本拥有独立的原子槽位，仅共享不可变的缓存快照指针。
func (s *State) copyTaintCache(from *State) {
	if from.cachedTaint == nil {
		return
	}
	p := new(atomic.Pointer[taintCache])
	if cur := from.cachedTaint.Load(); cur != nil {
		p.Store(cur)
	}
	s.cachedTaint = p
}

// fork 仅用于试算。副本若要在返回后继续存活，须对原投影调用 shareMaps。
func (s *State) fork() *State {
	cp := *s
	cp.ownedMaps = nil
	cp.cachedTaint = nil
	cp.History = slices.Clip(s.History)
	cp.Inputs = slices.Clone(s.Inputs)
	if s.ActiveCall != nil {
		c := *s.ActiveCall
		cp.ActiveCall = &c
	}
	return &cp
}

// 每张表仅在共享后的首次写入前分离。Execution、Schedule 和披露字节均整项替换，
// 不原地修改已有值。重答索引与待处理通话工具在各自写入点复制。
func (s *State) ensureWritable(mask uint32) {
	if s.ownedMaps == nil {
		s.ownedMaps = new(atomic.Uint32)
	}
	owned := s.ownedMaps.Load()
	need := mask &^ owned
	if need == 0 {
		return
	}
	if need&executionsMap != 0 {
		s.Executions = maps.Clone(s.Executions)
	}
	if need&dispatchedMap != 0 {
		s.DispatchedEffects = maps.Clone(s.DispatchedEffects)
	}
	if need&effectStatesMap != 0 {
		s.EffectStates = maps.Clone(s.EffectStates)
	}
	if need&disclosuresMap != 0 {
		s.EffectDisclosures = maps.Clone(s.EffectDisclosures)
	}
	if need&schedulesMap != 0 {
		s.Schedules = maps.Clone(s.Schedules)
	}
	if need&streamToolsMap != 0 {
		s.streamToolRequests = maps.Clone(s.streamToolRequests)
	}
	s.ownedMaps.Store(owned | mask)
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
	// 末尾提案没有后继事件需要读取它的写入结果。
	if n := len(events); n > 0 && events[n-1].GetProposalAccepted() != nil && s.pendingSchedule == nil {
		st := s
		if n > 1 {
			var err error
			st, err = s.preview(events[:n-1]...)
			if err != nil {
				return err
			}
		}
		e := events[n-1]
		if e.GetSeq() == 0 {
			e = withSeq(e, st.Seq+1)
		}
		err := st.checkHeader(e)
		if err == nil {
			err = st.proposalEvent(e, e.GetProposalAccepted(), true)
		}
		if err != nil {
			return fmt.Errorf("session %s seq %d: %w", e.GetSessionId(), e.GetSeq(), err)
		}
		return nil
	}
	_, err := s.preview(events...)
	return err
}

func (s *State) after(events ...*v2.Event) (*State, error) {
	cp, err := s.preview(events...)
	if err == nil {
		s.shareMaps()
		cp.copyTaintCache(s)
	}
	return cp, err
}

func (s *State) preview(events ...*v2.Event) (*State, error) {
	if s.pendingSchedule != nil {
		return nil, fmt.Errorf("cannot append after an unpaired ScheduleFired")
	}
	cp := s.fork()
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
