package session

import (
	"slices"
	"strings"
	"time"
)

// ExecutionIndex 是执行记录的只读视图。零值为空，写入口统一在 State.setExecution。
// 分支只复制改动路径上的树节点。历史记录和嵌套字节由各投影只读共享。
type ExecutionIndex struct {
	projectionIndex[*Execution]
	active          []*Execution
	pending, failed projectionIndex[*Execution]
	latest          time.Time
}

// NewExecutionIndex 从尚无回执的执行记录构建索引。传入的内嵌对象必须保持只读。
func NewExecutionIndex(records ...Execution) ExecutionIndex {
	var index ExecutionIndex
	for _, record := range records {
		index.put(&record, EffectIndex{}, 0)
	}
	return index
}

// LastRequestedAt 记录最近一次请求时间。执行接管沿用原请求时间。
func (x ExecutionIndex) LastRequestedAt() time.Time { return x.latest }

func (x ExecutionIndex) fork() ExecutionIndex {
	x.projectionIndex = x.projectionIndex.fork()
	x.active = slices.Clone(x.active)
	x.pending = x.pending.fork()
	x.failed = x.failed.fork()
	return x
}

func (x *ExecutionIndex) put(exec *Execution, effects EffectIndex, seq uint64) {
	var work doneEffects
	if exec.Status == ExecutionDone {
		for _, id := range exec.EffectIDs {
			work.observe(effects.items.Get(id), exec.ConsumedSeq)
			if work.pending {
				break
			}
		}
	}
	if exec.FirstResultSeq == 0 && (exec.Status == ExecutionFailed || (exec.Status == ExecutionDone && !work.pending && !work.failed)) {
		exec.FirstResultSeq = seq
	}
	old, _ := x.set(exec.ExecID, exec)
	x.indexRecord(exec, old)
	if old != nil && old.Status == ExecutionDone {
		x.pending.remove(exec.ExecID)
		x.failed.remove(exec.ExecID)
	}
	switch {
	case work.pending:
		x.pending.set(exec.ExecID, exec)
	case work.failed:
		x.failed.set(exec.ExecID, exec)
	}
}

func (x *ExecutionIndex) indexRecord(exec, old *Execution) {
	if exec.RequestedAt.After(x.latest) {
		x.latest = exec.RequestedAt
	}
	if !exec.Active && (old == nil || !old.Active) {
		return
	}
	i, exists := slices.BinarySearchFunc(x.active, exec.ExecID, func(a *Execution, id string) int {
		return strings.Compare(a.ExecID, id)
	})
	switch {
	case !exec.Active:
		x.active = slices.Delete(x.active, i, i+1)
	case exists:
		x.active[i] = exec
	default:
		x.active = slices.Insert(x.active, i, exec)
	}
}

func (s *State) setExecution(exec Execution) {
	s.ensureWritable(executionsMap)
	s.Executions.put(&exec, s.EffectStates, s.Seq+1)
}

type doneEffects struct{ pending, failed bool }

func (w *doneEffects) observe(tr *EffectTrack, consumed uint64) {
	if tr == nil || tr.pending() {
		w.pending = true
	} else if tr.unhandledFailure(consumed) {
		w.failed = true
	}
}

// DoneWork 按执行编号选择完成后仍需派发或处理失败的执行。先处理未决动作。
func (s *State) DoneWork() (pending, failed *Execution) {
	if s == nil || s.Closed != nil {
		return nil, nil
	}
	return s.Executions.pending.first(), s.Executions.failed.first()
}
