package pg

import "container/list"

// lru 是按最近使用淘汰的缓存。容量满时整体清空会让所有等待者同时回退到查询（活跃键多于容量时反复发生），
// 按最近使用淘汰只影响最久不用的键。
type lru struct {
	cap   int
	order *list.List // 前端最近使用
	items map[string]*list.Element
}

type lruEntry struct {
	key   string
	value uint64
}

func newLRU(capacity int) *lru {
	return &lru{cap: capacity, order: list.New(), items: map[string]*list.Element{}}
}

func (c *lru) get(key string) (uint64, bool) {
	e, ok := c.items[key]
	if !ok {
		return 0, false
	}
	c.order.MoveToFront(e)
	return e.Value.(*lruEntry).value, true
}

func (c *lru) put(key string, value uint64) {
	if e, ok := c.items[key]; ok {
		e.Value.(*lruEntry).value = value
		c.order.MoveToFront(e)
		return
	}
	c.items[key] = c.order.PushFront(&lruEntry{key, value})
	if c.order.Len() > c.cap {
		delete(c.items, c.order.Remove(c.order.Back()).(*lruEntry).key)
	}
}

func (c *lru) clear() {
	c.order.Init()
	clear(c.items)
}
