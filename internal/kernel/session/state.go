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
	DelegatedExecID string
	Schedules       map[string]*Schedule
	Executions      ExecutionIndex
	EffectStates    EffectIndex
	// pendingSchedule 仅在同批 ScheduleFired 与紧随其后的 InputAccepted 之间存在。
	pendingSchedule *v2.Event
	// ownedMaps 仅记录运行期独占写权限，不属于快照。nil 与零均视作共享。
	ownedMaps *atomic.Uint32
	// cachedTaint 与 schedulesRev 仅用于运行期增量污点缓存，不属于快照。
	cachedTaint  *atomic.Pointer[taintCache]
	schedulesRev uint64
	// tailEvents 仅用于运行期缓存末尾连续事件（最多 maxTailEvents 条），避免 BuildDecideRequest/checkCommitBarrier 回查日志。
	tailEvents []*v2.Event
	// noSummariesGen 与 tombstoneCleanGen 记录 LoadProjection 确认该会话无摘要检查点且无墓碑时的代数。
	noSummariesGen    uint64
	tombstoneCleanGen uint64
	// readyEffects 仅用于运行期缓存刚在同进程提案事务中创建的 Ready effect 记录，避免立刻再查库。
	readyEffects map[string]any
}

// NoSummaryCheckpointsClean 报告当前无摘要检查点提示在给定代数下是否仍然有效。
func (s *State) NoSummaryCheckpointsClean(curSummaryGen, curTombstoneGen uint64) bool {
	return s != nil && curSummaryGen != 0 && curTombstoneGen != 0 &&
		s.noSummariesGen == curSummaryGen && s.tombstoneCleanGen == curTombstoneGen
}

// SetNoSummaryCheckpointsClean 记录 LoadProjection 确认无摘要检查点且无墓碑时的代数。
func (s *State) SetNoSummaryCheckpointsClean(summaryGen, tombstoneGen uint64) {
	if s == nil {
		return
	}
	s.noSummariesGen = summaryGen
	s.tombstoneCleanGen = tombstoneGen
}

// CacheReadyEffect 缓存刚在提交事务内创建的 Ready 效果对象。
func (s *State) CacheReadyEffect(effectID string, row any) {
	if s == nil || effectID == "" || row == nil {
		return
	}
	if s.readyEffects == nil {
		s.readyEffects = make(map[string]any)
	}
	s.readyEffects[effectID] = row
}

// TakeReadyEffect 取出并消费缓存的 Ready 效果对象（不命中返回 false），确保冲突重试回源读取。
func (s *State) TakeReadyEffect(effectID string) (any, bool) {
	if s == nil || len(s.readyEffects) == 0 {
		return nil, false
	}
	v, ok := s.readyEffects[effectID]
	if ok {
		delete(s.readyEffects, effectID)
	}
	return v, ok
}

// ClearReadyEffects 清空所有缓存的 Ready 效果对象。
func (s *State) ClearReadyEffects() {
	if s != nil {
		s.readyEffects = nil
	}
}

func (s *State) dropReadyEffect(effectID string) {
	if s != nil && len(s.readyEffects) > 0 {
		delete(s.readyEffects, effectID)
	}
}

const maxTailEvents = 512

func (s *State) recordTailEvent(e *v2.Event) {
	if s == nil || e == nil || e.GetSeq() == 0 {
		return
	}
	n := len(s.tailEvents)
	if n > 0 && s.tailEvents[n-1].GetSeq()+1 != e.GetSeq() {
		s.tailEvents = s.tailEvents[:0]
		n = 0
	}
	if n >= maxTailEvents {
		copy(s.tailEvents, s.tailEvents[1:])
		s.tailEvents[n-1] = e
		return
	}
	s.tailEvents = append(s.tailEvents, e)
}

// CachedEventsRange 在本地尾部缓存完整覆盖 (after, through] 时返回对应切片（只读）。
func (s *State) CachedEventsRange(after, through uint64) ([]*v2.Event, bool) {
	if s == nil || through > s.Seq || after > through {
		return nil, false
	}
	if after == through {
		return nil, true
	}
	n := len(s.tailEvents)
	if n == 0 {
		return nil, false
	}
	first := s.tailEvents[0].GetSeq()
	last := s.tailEvents[n-1].GetSeq()
	if last != s.Seq || after+1 < first || through > last {
		return nil, false
	}
	startOff := after + 1 - first
	endOff := through - first + 1
	if startOff >= uint64(n) || endOff > uint64(n) || startOff >= endOff {
		return nil, false
	}
	return s.tailEvents[startOff:endOff], true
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
	if s == nil || len(s.Executions.active) == 0 {
		return nil
	}
	return s.Executions.active[0]
}

// HasActiveInputExecution 报告是否存在由非 steered InputAccepted 启动且仍活跃的 Execution。
// 独立的无输入编排执行（例如理赔主流程）不应阻塞定时任务触发。
func (s *State) HasActiveInputExecution() bool {
	if s.Active() == nil {
		return false
	}
	for _, ref := range s.Inputs {
		if !ref.Steered {
			if exec := s.Executions.Get(ref.ExecID); exec != nil && exec.Active {
				return true
			}
		}
	}
	for _, e := range s.History {
		if in := e.GetInputAccepted(); in != nil && !in.GetSteered() {
			if exec := s.Executions.Get(in.GetExecId()); exec != nil && exec.Active {
				return true
			}
		}
	}
	return false
}

const (
	executionsMap uint32 = 1 << iota
	effectStatesMap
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
	cp.tailEvents = slices.Clip(s.tailEvents)
	cp.readyEffects = maps.Clone(s.readyEffects)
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
		s.Executions = s.Executions.fork()
	}
	if need&effectStatesMap != 0 {
		s.EffectStates.items = s.EffectStates.items.fork()
	}
	if need&schedulesMap != 0 {
		s.Schedules = maps.Clone(s.Schedules)
	}
	if need&streamToolsMap != 0 {
		s.streamToolRequests = maps.Clone(s.streamToolRequests)
	}
	s.ownedMaps.Store(owned | mask)
}

// Check 校验 events 能否依次应用到 s 之后，不修改 s。
func (s *State) Check(events ...*v2.Event) error {
	// 只预演前缀。最后一条提案经过同样的检查，无需再物化一份投影。
	if len(events) > 0 && s.pendingSchedule == nil {
		if last := events[len(events)-1]; last.GetProposalAccepted() != nil {
			st := s
			if len(events) > 1 {
				var err error
				st, err = s.preview(events[:len(events)-1], nil)
				if err != nil {
					return err
				}
			}
			e := last
			if e.GetSeq() == 0 {
				e = withSeq(e, st.Seq+1)
			}
			if err := st.checkNext(e); err != nil {
				return eventError(e, err)
			}
			_, _, err := st.planProposal(e, e.GetProposalAccepted())
			return eventError(e, err)
		}
	}
	_, err := s.preview(events, nil)
	return err
}

// 预演时可以按事件读取应用前的状态。回调不得修改投影，也不能在整批提交前产生外部副作用。
func (s *State) preview(events []*v2.Event, before func(*State, *v2.Event)) (*State, error) {
	if s.pendingSchedule != nil {
		return nil, fmt.Errorf("cannot append after an unpaired ScheduleFired")
	}
	cp := s.fork()
	for i, e := range events {
		if e.GetSeq() == 0 {
			e = withSeq(e, s.Seq+uint64(i)+1)
		}
		if before != nil {
			before(cp, e)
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
	return eventError(e, s.apply(e))
}

func eventError(e *v2.Event, err error) error {
	if err != nil {
		return fmt.Errorf("session %s seq %d: %w", e.GetSessionId(), e.GetSeq(), err)
	}
	return nil
}
