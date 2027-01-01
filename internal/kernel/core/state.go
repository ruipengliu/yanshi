package core

import (
	"fmt"
	"maps"
	"slices"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// State 是 Session 在某个 seq 处的投影。
type State struct {
	SessionID           string
	Seq                 uint64
	Created             *v1.SessionCreated
	CreatedEnvelope     *v1.EventEnvelope
	compactedDisclosure *v1.EventEnvelope
	// Target 是当前生效的执行目标（创建时取自 SessionCreated.target，切换时由 TargetSwitched 更新）。
	Target *v1.TargetRef
	// SupersededExecs 记录已被重答替代的历史 Execution ID；写时复制，副本间只读共享。
	SupersededExecs map[string]bool
	// ContextFacts 只保留构成授权、重答与调度依赖的事实。
	// 完整对话和已交付的回复由服务按固定水位从日志读取。
	ContextFacts []*v1.Event
	// Closed 非 nil 表示 Session 已关闭；此后仅允许追加符合条件的迟到 EffectEvidenceRecorded。
	Closed *v1.SessionClosed
	// Inputs 是最近 MaxRecentInputs 条带 ID 的输入摘要。
	Inputs []InputRef
	// DelegatedExecID 是委托派生的子 Session 中主委托 Execution ID。
	DelegatedExecID string
	Schedules       map[string]*Schedule
	Executions      ExecutionIndex
	EffectStates    EffectIndex
	// pendingSchedule 仅在同批 ScheduleFired 与紧随其后的 InputAccepted 之间存在。
	pendingSchedule *v1.Event
	// ownedMaps 仅记录运行期独占写权限，不属于快照。nil 与零均视作共享。
	ownedMaps *atomic.Uint32
	// cachedTaint 与 schedulesRev 仅用于运行期增量污点缓存，不属于快照。
	cachedTaint  *atomic.Pointer[taintCache]
	schedulesRev uint64
	// tailEvents 仅用于运行期缓存末尾连续事件（最多 maxTailEvents 条），避免 BuildDecideRequest/checkCommitBarrier 回查日志。
	tailEvents []*v1.Event
}

const maxTailEvents = 512

func (s *State) recordTailEvent(e *v1.Event) {
	if s == nil || e == nil || e.GetSeq() == 0 {
		return
	}
	n := len(s.tailEvents)
	if n > 0 && s.tailEvents[n-1].GetSeq()+1 != e.GetSeq() {
		s.tailEvents = nil
	} else if n >= maxTailEvents {
		// Clone 共享只读前缀。只移动窗口，不能覆盖旧投影仍在读取的槽位。
		s.tailEvents = s.tailEvents[1:]
	}
	s.tailEvents = append(s.tailEvents, e)
}

// CachedEventsRange 在本地尾部缓存完整覆盖 (after, through] 时返回对应切片（只读）。
func (s *State) CachedEventsRange(after, through uint64) ([]*v1.Event, bool) {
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
	return s.tailEvents[startOff:endOff:endOff], true
}

// Reduce 从空状态依次应用 events。
func Reduce(events []*v1.Event) (*State, error) {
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
	for _, e := range s.ContextFacts {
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
	cp.ContextFacts = slices.Clip(s.ContextFacts)
	cp.Inputs = slices.Clone(s.Inputs)
	cp.tailEvents = slices.Clip(s.tailEvents)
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
	s.ownedMaps.Store(owned | mask)
}

// Check 校验 events 能否依次应用到 s 之后，不修改 s。
func (s *State) Check(events ...*v1.Event) error {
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
func (s *State) preview(events []*v1.Event, before func(*State, *v1.Event)) (*State, error) {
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

func withSeq(e *v1.Event, seq uint64) *v1.Event {
	return &v1.Event{
		Id: e.GetId(), SessionId: e.GetSessionId(), Seq: seq, Time: e.GetTime(),
		Envelope: e.GetEnvelope(), Payload: e.GetPayload(),
	}
}

// Apply 把一个事件应用到状态上；事件违反状态机时返回错误且状态不变。
func (s *State) Apply(e *v1.Event) error {
	return eventError(e, s.apply(e))
}

func eventError(e *v1.Event, err error) error {
	if err != nil {
		return fmt.Errorf("session %s seq %d: %w", e.GetSessionId(), e.GetSeq(), err)
	}
	return nil
}

// 只有单纯的可信来源可以折叠。带工件、强制约束或外部来源的输出保留原始
// 授权上下文，包含尚未识别的约束。需要正文的调用方按固定水位读取原日志。
func (s *State) recordOutput(e *v1.Event) {
	t := historyEventTaint(e)
	provenance := t.Provenance
	t.Provenance = v1.Provenance_PROVENANCE_UNSPECIFIED
	if !isEmptyTaint(t) || len(EventArtifactRefs(e)) > 0 || hasDisclosureConstraint(TaintContext{Provenance: provenance}) {
		s.ContextFacts = append(s.ContextFacts, e)
		return
	}
	previous := s.compactedDisclosure.GetProvenance()
	if provenance == previous || provenance == v1.Provenance_PROVENANCE_UNSPECIFIED {
		return
	}
	combined := MergeTaint(TaintContext{Provenance: previous}, TaintContext{Provenance: provenance}).Provenance
	if combined != previous {
		if s.compactedDisclosure == nil {
			s.compactedDisclosure = &v1.EventEnvelope{}
		} else {
			s.compactedDisclosure = proto.CloneOf(s.compactedDisclosure)
		}
		s.compactedDisclosure.Provenance = combined
	}
}

func (tr EffectTrack) archiveDisclosure() bool {
	return tr.disclosureSeq != 0 && tr.OutcomeSeq > tr.disclosureSeq &&
		(tr.OutcomeKnowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED ||
			tr.OutcomeKnowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED ||
			tr.OutcomeKnowledge == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW)
}

// DisclosureBytes 返回仍内联保存在投影中的效果披露证据字节。
func (tr EffectTrack) DisclosureBytes() []byte { return tr.disclosure }

// DisclosureSeq 返回该效果对应提案事件的日志序号。
func (tr EffectTrack) DisclosureSeq() uint64 { return tr.disclosureSeq }

// OwnerID 返回该效果所属的执行 ID。
func (tr EffectTrack) OwnerID() string { return tr.ownerID }

// HasPendingSchedule 报告投影当前是否处于 ScheduleFired 与其配对 InputAccepted 之间。
func (s *State) HasPendingSchedule() bool { return s.pendingSchedule != nil }

// ShareMaps 标记内部可变映射进入只读共享态（写时复制边界）。
func (s *State) ShareMaps() { s.shareMaps() }

// RecordTailEvent 追加已提交事件到末尾滑动窗口缓存。
func (s *State) RecordTailEvent(e *v1.Event) { s.recordTailEvent(e) }

// Preview 在不修改原投影的前提下预演追加一批事件，返回新投影并复用只读缓存。
func (s *State) Preview(events []*v1.Event, before func(*State, *v1.Event)) (*State, error) {
	next, err := s.preview(events, before)
	if err != nil {
		return nil, err
	}
	s.shareMaps()
	next.copyTaintCache(s)
	return next, nil
}

// ProposalDisclosures 解析提案事件信封中携带的效果披露摘要映射。
func ProposalDisclosures(e *v1.Event, proposal *v1.ProposalAccepted) (map[string][]byte, error) {
	return proposalDisclosures(e, proposal)
}

// DelegatedInputID 是委托给子 Session 的任务的输入 ID。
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
	if IsScheduleInput(ref.ID) && s.pendingSchedule == nil {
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
