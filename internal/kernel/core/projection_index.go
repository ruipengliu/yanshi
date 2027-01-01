package core

import (
	"slices"
	"strings"
	"time"

	"github.com/tidwall/btree"
)

// 投影索引只允许整项替换。写时复制只更新通往目标键的路径，值引用的对象始终只读。
type projectionIndex[V any] struct {
	tree *btree.BTreeG[indexEntry[V]]
}

type indexEntry[V any] struct {
	id    string
	value V
}

func (x projectionIndex[V]) Len() int {
	if x.tree == nil {
		return 0
	}
	return x.tree.Len()
}

func (x projectionIndex[V]) Get(id string) V {
	v, _ := x.Lookup(id)
	return v
}

func (x projectionIndex[V]) Lookup(id string) (V, bool) {
	if x.tree == nil {
		var zero V
		return zero, false
	}
	item, ok := x.tree.Get(indexEntry[V]{id: id})
	return item.value, ok
}

// All 按编号升序遍历。回调对独立树头执行，允许回调读取或克隆原索引。
func (x projectionIndex[V]) All(yield func(string, V) bool) {
	if x.tree != nil {
		x.tree.IsoCopy().Scan(func(item indexEntry[V]) bool { return yield(item.id, item.value) })
	}
}

func (x projectionIndex[V]) fork() projectionIndex[V] {
	if x.tree != nil {
		x.tree = x.tree.IsoCopy()
	}
	return x
}

func (x *projectionIndex[V]) init() {
	if x.tree == nil {
		x.tree = btree.NewBTreeGOptions(func(a, b indexEntry[V]) bool { return a.id < b.id }, btree.Options{Degree: 8})
	}
}

// 快照按键有序，批量恢复时优先追加。乱序输入回到普通插入，重复键仍会报告。
func (x *projectionIndex[V]) load(id string, value V) (duplicate bool) {
	x.init()
	_, duplicate = x.tree.Load(indexEntry[V]{id: id, value: value})
	return duplicate
}

func (x *projectionIndex[V]) set(id string, value V) (V, bool) {
	x.init()
	prev, ok := x.tree.Set(indexEntry[V]{id: id, value: value})
	return prev.value, ok
}

func (x projectionIndex[V]) first() V {
	if x.tree != nil {
		item, _ := x.tree.Min()
		return item.value
	}
	var zero V
	return zero
}

func (x *projectionIndex[V]) remove(id string) {
	if x.tree != nil {
		x.tree.Delete(indexEntry[V]{id: id})
	}
}

// EffectIndex 把审批、派发、证据与披露依据保存在同一条记录里。
type EffectIndex struct{ items projectionIndex[*EffectTrack] }

func (x EffectIndex) Len() int { return x.items.Len() }

// 树节点仅存指针，避免比较键和分离分支时复制整个效果。调用方拿到值副本。
func (x EffectIndex) Lookup(id string) (EffectTrack, bool) {
	if tr := x.items.Get(id); tr != nil {
		return *tr, true
	}
	return EffectTrack{}, false
}

func (x EffectIndex) Get(id string) EffectTrack {
	tr, _ := x.Lookup(id)
	return tr
}

func (x EffectIndex) All(yield func(string, EffectTrack) bool) {
	x.items.All(func(id string, tr *EffectTrack) bool { return yield(id, *tr) })
}

func NewEffectIndex(tracks map[string]EffectTrack) EffectIndex {
	var x EffectIndex
	for id, tr := range tracks {
		x.items.set(id, &tr)
	}
	return x
}

func (s *State) setEffectTrack(id string, track EffectTrack) {
	s.ensureWritable(effectStatesMap)
	s.EffectStates.items.set(id, &track)
}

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
