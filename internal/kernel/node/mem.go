package node

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

// nodeKey 不含业务线：存储按 EndUser 寻址，Scope 另行约束授权。
type nodeKey struct {
	endUser string
	nodeID  string
}

// MemDirectory 是 Directory 的进程内实现。
type MemDirectory struct {
	Clock clock.Clock
	mu    sync.Mutex
	nodes map[nodeKey]*Info
	gens  map[nodeKey]uint64
	inbox *MemInbox
}

func NewMemDirectory(c clock.Clock) *MemDirectory {
	return &MemDirectory{Clock: c, nodes: map[nodeKey]*Info{}, gens: map[nodeKey]uint64{}}
}

// NewMemStores 让注销在清除设备登记时一并清除其 Inbox。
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
	cp.DispatchSelection = proto.CloneOf(info.DispatchSelection)
	cp.Label, cp.Online, cp.LastSeen = label, true, d.Clock.Now()
	cp.Capabilities = slices.Clone(info.Capabilities)
	d.nodes[key] = &cp
	d.gens[key]++
	return label, d.gens[key], nil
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
	cp.DispatchSelection = proto.CloneOf(n.DispatchSelection)
	return &cp, nil
}

func (d *MemDirectory) List(_ context.Context, scope Scope) ([]*Info, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []*Info
	for _, n := range d.nodes {
		if n.Scope == scope {
			cp := *n
			cp.DispatchSelection = proto.CloneOf(n.DispatchSelection)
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

type inboxRow struct {
	callID, sessionID string
	InboxPayload
}

type box struct {
	items   []inboxRow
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

func (m *MemInbox) Put(ctx context.Context, endUser, nodeID string, inv *v1.DispatchInvoke) error {
	return m.PutItem(ctx, endUser, nodeID, &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: inv}})
}

func (m *MemInbox) PutItem(_ context.Context, endUser, nodeID string, item *v1.InboxItem) error {
	payload, err := EncodeInboxItem(item)
	if err != nil {
		return err
	}
	id, sid, _ := InboxItemMeta(item)
	row := inboxRow{id, sid, payload}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := nodeKey{endUser, nodeID}
	b := m.boxes[key]
	if b == nil {
		b = &box{}
		m.boxes[key] = b
	}
	i := slices.IndexFunc(b.items, func(it inboxRow) bool { return it.callID == id })
	if i < 0 {
		b.items = append(b.items, row)
	} else {
		replace, err := b.items[i].ShouldReplace(item)
		if err != nil || !replace {
			return err
		}
		b.items[i] = row
	}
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
	i := slices.IndexFunc(b.items, func(it inboxRow) bool { return it.callID == callID })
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

func (m *MemInbox) Pending(ctx context.Context, endUser, nodeID string) ([]*v1.DispatchInvoke, uint64, error) {
	return DirectPending(m.PendingItems(ctx, endUser, nodeID))
}

func (m *MemInbox) PendingItems(_ context.Context, endUser, nodeID string) ([]*v1.InboxItem, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.boxes[nodeKey{endUser, nodeID}]
	if b == nil {
		return nil, 0, nil
	}
	var items []*v1.InboxItem
	for _, row := range b.items {
		metrics.RecordInboxPayload(row.Version)
		item, err := row.Decode()
		if err != nil {
			return nil, 0, err
		}
		items = append(items, item)
	}
	return items, b.version, nil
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
		b.items = slices.DeleteFunc(b.items, func(it inboxRow) bool { return it.sessionID == sessionID })
		if len(b.items) != before {
			b.version++
			m.notify(key)
		}
	}
	return nil
}

// HasSandboxInbox 报告独占 Inbox 是否还有调用或版本，供删除不变量检查。
func (m *MemInbox) HasSandboxInbox(_ context.Context, sessionID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := capname.SandboxNodeID(sessionID)
	for key := range m.boxes {
		if key.nodeID == id {
			return true, nil
		}
	}
	return false, nil
}

// HasEndUser 报告 Inbox 是否仍保存该 EndUser 的键，供删除不变量检查。
func (m *MemInbox) HasEndUser(_ context.Context, endUser string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key := range m.boxes {
		if key.endUser == endUser {
			return true, nil
		}
	}
	return false, nil
}

func (d *MemDirectory) DeleteScope(_ context.Context, scope Scope) ([]string, error) {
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
			delete(d.nodes, id)
			delete(d.gens, id)
		}
	}
	if d.inbox != nil {
		for id := range d.inbox.boxes {
			if id.endUser == scope.EndUser && d.nodes[id] == nil && !capname.IsSandboxNode(id.nodeID) {
				delete(d.inbox.boxes, id)
				d.inbox.notify(id)
			}
		}
	}
	sort.Strings(ids)
	return ids, nil
}
