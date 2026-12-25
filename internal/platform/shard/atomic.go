package shard

import (
	"fmt"
	"slices"
	"sync/atomic"
)

// AtomicLocator 支持在不重建连接池的情况下原子切换槽位路由表。
type AtomicLocator struct {
	cur     atomic.Pointer[Locator]
	allowed map[int]bool
}

// NewAtomicLocator 构造以 initial 为初始版本的热重载路由表；allowedShards 限制后续允许切换到的分片集合。
func NewAtomicLocator(initial Locator, allowedShards []int) *AtomicLocator {
	allowed := make(map[int]bool, len(allowedShards))
	for _, id := range allowedShards {
		allowed[id] = true
	}
	if len(allowed) == 0 {
		for _, id := range initial.Shards() {
			allowed[id] = true
		}
	}
	a := &AtomicLocator{allowed: allowed}
	cp := initial
	a.cur.Store(&cp)
	return a
}

// Load 无锁读取当前生效的不可变 Locator 快照。
func (a *AtomicLocator) Load() Locator {
	if a == nil {
		return Locator{}
	}
	p := a.cur.Load()
	if p == nil {
		return Locator{}
	}
	return *p
}

// Swap 原子切换为 next，要求 next 有效且其全部目标分片都在已装配分片集合中。
func (a *AtomicLocator) Swap(next Locator) error {
	if !next.table.valid || next.version == "" {
		return fmt.Errorf("shard: cannot swap to invalid locator")
	}
	nextShards := next.Shards()
	if len(nextShards) == 0 {
		return fmt.Errorf("shard: cannot swap to empty locator")
	}
	for _, id := range nextShards {
		if !a.allowed[id] {
			return fmt.Errorf("shard: target shard %d is not assembled", id)
		}
	}
	if !slices.Contains(nextShards, 0) {
		return fmt.Errorf("shard: control shard 0 is required")
	}
	cp := next
	a.cur.Store(&cp)
	return nil
}
