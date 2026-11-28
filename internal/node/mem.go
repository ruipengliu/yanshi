package node

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"

	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/clock"
)

// nodeKey 不含业务线：存储按 EndUser 寻址，Scope 另行约束授权。
type nodeKey struct {
	endUser string
	nodeID  string
}

// MemDirectory 是 Directory 的进程内实现。
type MemDirectory struct {
	Clock   clock.Clock
	mu      sync.Mutex
	nodes   map[nodeKey]*Info
	gens    map[nodeKey]uint64
	nextGen uint64
	inbox   *MemInbox
}

func NewMemDirectory(c clock.Clock) *MemDirectory {
	return &MemDirectory{Clock: c, nodes: map[nodeKey]*Info{}, gens: map[nodeKey]uint64{}}
}

// NewMemStores 组装共享 Node 归属的目录与 Inbox。
func NewMemStores(c clock.Clock) (*MemDirectory, *MemInbox) {
	d, in := NewMemDirectory(c), NewMemInbox()
	d.inbox = in
	return d, in
}

func (d *MemDirectory) Register(_ context.Context, info Info) (string, uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := nodeKey{info.Scope.EndUser, info.NodeID}
	if old := d.nodes[key]; old != nil && old.Scope != info.Scope {
		return "", 0, fmt.Errorf("node %s belongs to another scope", info.NodeID)
	}
	base := SanitizeLabel(info.Label)
	label := base
	for n := 2; d.labelTaken(info.Scope, label, info.NodeID); n++ {
		label = fmt.Sprintf("%s-%d", base, n)
	}
	cp := info
	cp.Label, cp.Online, cp.LastSeen = label, true, d.Clock.Now()
	cp.Capabilities = slices.Clone(info.Capabilities)
	d.nodes[key] = &cp
	// 删除后仍需拒绝旧连接的断线。计数器不含 EndUser 或 Node ID。
	d.nextGen++
	d.gens[key] = d.nextGen
	return label, d.nextGen, nil
}

func (d *MemDirectory) labelTaken(scope Scope, label, self string) bool {
	for id, n := range d.nodes {
		if id.nodeID != self && n.Scope == scope && n.Label == label {
			return true
		}
	}
	return false
}

func (d *MemDirectory) SetOffline(_ context.Context, endUser, nodeID string, gen uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := d.nodes[nodeKey{endUser, nodeID}]
	if n == nil {
		return ErrNotFound
	}
	if d.gens[nodeKey{endUser, nodeID}] == gen {
		n.Online, n.LastSeen = false, d.Clock.Now()
	}
	return nil
}

func (d *MemDirectory) Get(_ context.Context, endUser, nodeID string) (*Info, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := d.nodes[nodeKey{endUser, nodeID}]
	if n == nil {
		return nil, ErrNotFound
	}
	cp := *n
	return &cp, nil
}

func (d *MemDirectory) List(_ context.Context, scope Scope) ([]*Info, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []*Info
	for _, n := range d.nodes {
		if n.Scope == scope {
			cp := *n
			out = append(out, &cp)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Label < out[j].Label })
	return out, nil
}

// MemInbox 是 Inbox 的进程内实现。
type MemInbox struct {
	mu      sync.Mutex
	boxes   map[nodeKey]*box
	waiters map[nodeKey]*inboxWaiters
}

type box struct {
	items   []*v1.Invoke
	version uint64
}

type inboxWaiters struct {
	changed chan struct{}
	count   int
}

func NewMemInbox() *MemInbox {
	return &MemInbox{boxes: map[nodeKey]*box{}, waiters: map[nodeKey]*inboxWaiters{}}
}

// notify 唤醒当前等待者。等待中的键与 Inbox 数据分开，取消后也会释放。
func (m *MemInbox) notify(key nodeKey) {
	if w := m.waiters[key]; w != nil {
		close(w.changed)
		delete(m.waiters, key)
	}
}

func (m *MemInbox) Put(_ context.Context, endUser, nodeID string, inv *v1.Invoke) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := nodeKey{endUser, nodeID}
	b := m.boxes[key]
	if b == nil {
		b = &box{}
		m.boxes[key] = b
	}
	for i, it := range b.items {
		if it.GetCallId() == inv.GetCallId() {
			if Extends(it, inv) {
				b.items[i] = proto.Clone(inv).(*v1.Invoke)
				b.version++
				m.notify(key)
			}
			return nil
		}
	}
	b.items = append(b.items, proto.Clone(inv).(*v1.Invoke))
	b.version++
	m.notify(key)
	return nil
}

func (m *MemInbox) Remove(_ context.Context, endUser, nodeID, callID string) error {
	return m.remove(endUser, nodeID, callID, false)
}

func (m *MemInbox) RemoveAndDropEmptyVersion(_ context.Context, endUser, nodeID, callID string) error {
	return m.remove(endUser, nodeID, callID, true)
}

func (m *MemInbox) remove(endUser, nodeID, callID string, dropEmptyVersion bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := nodeKey{endUser, nodeID}
	b := m.boxes[key]
	if b == nil {
		return nil
	}
	i := slices.IndexFunc(b.items, func(it *v1.Invoke) bool { return it.GetCallId() == callID })
	if i >= 0 {
		b.items = slices.Delete(b.items, i, i+1)
	}
	if dropEmptyVersion && len(b.items) == 0 {
		delete(m.boxes, key)
		m.notify(key)
	} else if i >= 0 {
		b.version++
		m.notify(key)
	}
	return nil
}

func (m *MemInbox) Pending(_ context.Context, endUser, nodeID string) ([]*v1.Invoke, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.boxes[nodeKey{endUser, nodeID}]
	if b == nil {
		return nil, 0, nil
	}
	return slices.Clone(b.items), b.version, nil
}

func (m *MemInbox) Wait(ctx context.Context, endUser, nodeID string, version uint64) error {
	m.mu.Lock()
	key := nodeKey{endUser, nodeID}
	var current uint64
	if b := m.boxes[key]; b != nil {
		current = b.version
	}
	if current != version {
		m.mu.Unlock()
		return nil
	}
	w := m.waiters[key]
	if w == nil {
		w = &inboxWaiters{changed: make(chan struct{})}
		m.waiters[key] = w
	}
	w.count++
	m.mu.Unlock()
	select {
	case <-ctx.Done():
		m.mu.Lock()
		w.count--
		if w.count == 0 && m.waiters[key] == w {
			delete(m.waiters, key)
		}
		m.mu.Unlock()
		return ctx.Err()
	case <-w.changed:
		return nil
	}
}

func (m *MemInbox) RemoveSession(_ context.Context, endUser, sessionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	sandboxID := capname.SandboxNodeID(sessionID)
	for key, b := range m.boxes {
		if endUser != "" && key.endUser != endUser {
			continue
		}
		if key.nodeID == sandboxID {
			delete(m.boxes, key)
			m.notify(key)
			continue
		}
		before := len(b.items)
		b.items = slices.DeleteFunc(b.items, func(it *v1.Invoke) bool { return it.GetSessionId() == sessionID })
		if len(b.items) != before {
			b.version++
			m.notify(key)
		}
	}
	return nil
}

// HasBox 报告是否还有该 Node 的 Inbox 键，供删除不变量检查。
func (m *MemInbox) HasBox(endUser, nodeID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.boxes[nodeKey{endUser, nodeID}] != nil
}

// HasSandboxInbox 按沙箱 Node ID 检查所有 EndUser，供删除不变量检查。
func (m *MemInbox) HasSandboxInbox(sessionID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := capname.SandboxNodeID(sessionID)
	for key := range m.boxes {
		if key.nodeID == id {
			return true
		}
	}
	return false
}

// HasEndUser 报告是否还保存该 EndUser 的 Inbox 键，供删除不变量检查。
func (m *MemInbox) HasEndUser(endUser string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key := range m.boxes {
		if key.endUser == endUser {
			return true
		}
	}
	return false
}

// HasGeneration 报告是否仍保存该 Node 的连接代数，供删除不变量检查。
func (d *MemDirectory) HasGeneration(endUser, nodeID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.gens[nodeKey{endUser, nodeID}]
	return ok
}

// HasEndUserGenerations 报告是否还保存该 EndUser 的连接代数，供删除不变量检查。
func (d *MemDirectory) HasEndUserGenerations(endUser string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for key := range d.gens {
		if key.endUser == endUser {
			return true
		}
	}
	return false
}

func (d *MemDirectory) DeleteScope(_ context.Context, scope Scope) ([]string, error) {
	return d.deleteScope(scope, false)
}

func (d *MemDirectory) deleteScope(scope Scope, sweepOrphans bool) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.inbox != nil {
		d.inbox.mu.Lock()
		defer d.inbox.mu.Unlock()
	}
	var ids []string
	for id, n := range d.nodes {
		if n.Scope == scope {
			ids = append(ids, id.nodeID)
			if d.inbox != nil {
				delete(d.inbox.boxes, id)
				d.inbox.notify(id)
			}
			delete(d.nodes, id)
			delete(d.gens, id)
		}
	}
	if sweepOrphans && d.inbox != nil {
		// 节点 ID 在同一 EndUser 下跨业务线唯一。保留所有仍登记的 Node 和 Session 独占的沙箱 Inbox。
		for key := range d.inbox.boxes {
			if key.endUser == scope.EndUser && d.nodes[key] == nil && !capname.IsSandboxNode(key.nodeID) {
				delete(d.inbox.boxes, key)
				d.inbox.notify(key)
			}
		}
	}
	sort.Strings(ids)
	return ids, nil
}

func (d *MemDirectory) DeleteEndUser(_ context.Context, bl, eu string) error {
	_, err := d.deleteScope(Scope{BusinessLine: bl, EndUser: eu}, true)
	return err
}
