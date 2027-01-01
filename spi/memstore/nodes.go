package memstore

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type nodeDirectory struct{ e *Engine }
type nodeInbox struct{ e *Engine }

var (
	_ storage.NodeDirectory = nodeDirectory{}
	_ storage.NodeInbox     = nodeInbox{}
)

var labelInvalidRe = regexp.MustCompile(`[^a-z0-9-]+`)

func sanitizeNodeLabel(s string) string {
	s = strings.Trim(labelInvalidRe.ReplaceAllString(strings.ToLower(s), "-"), "-")
	if len(s) > 24 {
		s = strings.TrimRight(s[:24], "-")
	}
	if s == "" {
		return "node"
	}
	if s == "agent" || s == "sandbox" {
		return s + "-device"
	}
	return s
}

func (d nodeDirectory) Register(ctx context.Context, info storage.NodeInfo) (string, uint64, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	k := nodeKey{endUser: info.Scope.EndUser, nodeID: info.NodeID}
	if old := d.e.nodes[k]; old != nil && old.Scope != info.Scope {
		return "", 0, fmt.Errorf("node %s belongs to another scope", info.NodeID)
	}
	base := sanitizeNodeLabel(info.Label)
	label := base
	for n := 2; d.e.labelTakenLocked(info.Scope, label, info.NodeID); n++ {
		label = fmt.Sprintf("%s-%d", base, n)
	}
	cp := info
	cp.Label = label
	cp.Online = true
	cp.LastSeen = d.e.now()
	cp.Capabilities = v1.CloneNodeCapabilities(info.Capabilities)
	cp.DispatchSelection = v1.CloneDispatchSelection(info.DispatchSelection)
	gen := d.e.nodeGens[k] + 1
	if err := d.e.persistNodeLocked(cp, gen); err != nil {
		return "", 0, err
	}
	d.e.nodes[k] = &cp
	d.e.nodeGens[k] = gen
	return label, gen, nil
}

func (e *Engine) labelTakenLocked(scope storage.NodeScope, label, self string) bool {
	for id, n := range e.nodes {
		if id.nodeID != self && n.Scope == scope && n.Label == label {
			return true
		}
	}
	return false
}

func (d nodeDirectory) SetOffline(ctx context.Context, endUser, nodeID string, gen uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	k := nodeKey{endUser: endUser, nodeID: nodeID}
	n := d.e.nodes[k]
	if n == nil {
		return storage.ErrNodeNotFound
	}
	if d.e.nodeGens[k] != gen {
		return nil
	}
	cp := *n
	cp.Online = false
	cp.LastSeen = d.e.now()
	cp.Capabilities = v1.CloneNodeCapabilities(n.Capabilities)
	cp.DispatchSelection = v1.CloneDispatchSelection(n.DispatchSelection)
	if err := d.e.persistNodeLocked(cp, d.e.nodeGens[k]); err != nil {
		return err
	}
	d.e.nodes[k] = &cp
	return nil
}

func (d nodeDirectory) Get(ctx context.Context, endUser, nodeID string) (*storage.NodeInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	n := d.e.nodes[nodeKey{endUser: endUser, nodeID: nodeID}]
	if n == nil {
		return nil, storage.ErrNodeNotFound
	}
	cp := *n
	cp.Capabilities = v1.CloneNodeCapabilities(n.Capabilities)
	cp.DispatchSelection = v1.CloneDispatchSelection(n.DispatchSelection)
	return &cp, nil
}

func (d nodeDirectory) List(ctx context.Context, scope storage.NodeScope) ([]*storage.NodeInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	var out []*storage.NodeInfo
	for _, n := range d.e.nodes {
		if n.Scope == scope {
			cp := *n
			cp.Capabilities = v1.CloneNodeCapabilities(n.Capabilities)
			cp.DispatchSelection = v1.CloneDispatchSelection(n.DispatchSelection)
			out = append(out, &cp)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Label < out[j].Label })
	return out, nil
}

func (d nodeDirectory) DeleteScope(ctx context.Context, scope storage.NodeScope) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	if err := d.e.persistLocked(walOpDeleteNodesEU, [2]string{scope.BusinessLine, scope.EndUser}); err != nil {
		return nil, err
	}
	return d.e.applyDeleteNodesEULocked(scope.BusinessLine, scope.EndUser), nil
}

func (e *Engine) applyDeleteNodesEULocked(businessLine, endUser string) []string {
	var ids []string
	for k, n := range e.nodes {
		if n.Scope.BusinessLine == businessLine && n.Scope.EndUser == endUser {
			ids = append(ids, k.nodeID)
			delete(e.nodes, k)
			delete(e.nodeGens, k)
			delete(e.inbox, k)
		}
	}
	sort.Strings(ids)
	return ids
}

// --- NodeInbox ---

func extractInboxIdentity(item *v1.InboxItem) (callID, sessionID string, err error) {
	if item == nil {
		return "", "", storage.ErrNodeUnsupportedPayload
	}
	raw, err := v1.MarshalInboxItem(item)
	if err != nil {
		return "", "", fmt.Errorf("%w: %w", storage.ErrNodeUnsupportedPayload, err)
	}
	validated, err := v1.DecodeInboxItemProto(raw)
	if err != nil {
		return "", "", fmt.Errorf("%w: %w", storage.ErrNodeUnsupportedPayload, err)
	}
	switch x := validated.Item.(type) {
	case *v1.InboxItem_Invoke:
		sid := x.Invoke.GetSessionId()
		if sid == "" && x.Invoke.GetDispatch() != nil {
			sid = x.Invoke.GetDispatch().GetCommand().GetSessionId()
		}
		return x.Invoke.GetCallId(), sid, nil
	case *v1.InboxItem_ForgetSession:
		// ForgetSession belongs to the device forget flow, not the deleted session's invoke rows.
		return x.ForgetSession.GetCallId(), "", nil
	default:
		return "", "", storage.ErrNodeUnsupportedPayload
	}
}

func (in nodeInbox) notifyLocked(k nodeKey) {
	if w := in.e.inboxWaiters[k]; w != nil {
		close(w.changed)
		w.changed = make(chan struct{})
	}
}

func (in nodeInbox) Put(ctx context.Context, endUser, nodeID string, inv *v1.DispatchInvoke) error {
	return in.PutItem(ctx, endUser, nodeID, &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: inv}})
}

func (in nodeInbox) PutItem(ctx context.Context, endUser, nodeID string, item *v1.InboxItem) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	callID, sessionID, err := extractInboxIdentity(item)
	if err != nil {
		return err
	}
	raw, err := v1.MarshalInboxItem(item)
	if err != nil {
		return err
	}
	k := nodeKey{endUser: endUser, nodeID: nodeID}
	in.e.mu.Lock()
	b := in.e.inbox[k]
	if b == nil {
		b = &inboxBox{}
	}
	existingIdx := -1
	for i, row := range b.items {
		if row.callID == callID {
			existingIdx = i
			break
		}
	}
	if existingIdx >= 0 {
		cur := b.items[existingIdx]
		if cur.sessionID != sessionID {
			in.e.mu.Unlock()
			return storage.ErrNodeConflict
		}
		curItem, err := v1.DecodeInboxItemProto(cur.payload)
		if err != nil {
			in.e.mu.Unlock()
			return err
		}
		replace, err := shouldReplaceInboxItem(curItem, item)
		if err != nil {
			in.e.mu.Unlock()
			return err
		}
		if !replace {
			in.e.mu.Unlock()
			return nil
		}
	}
	ver := b.version + 1
	row := inboxRow{callID: callID, sessionID: sessionID, payload: raw, version: ver}
	if err := in.e.persistLocked(walOpPutInbox, walPutInbox{
		EndUser: endUser,
		NodeID:  nodeID,
		Row:     inboxRowJSON{CallID: row.callID, SessionID: row.sessionID, Payload: row.payload, Version: row.version},
	}); err != nil {
		in.e.mu.Unlock()
		return err
	}
	in.e.inbox[k] = b
	b.version = ver
	if existingIdx >= 0 {
		b.items[existingIdx] = row
	} else {
		b.items = append(b.items, row)
	}
	in.notifyLocked(k)
	in.e.mu.Unlock()
	in.e.notify(eventbus.TopicInbox, endUser+":"+nodeID)
	return nil
}

func shouldReplaceInboxItem(cur, next *v1.InboxItem) (bool, error) {
	if next.GetForgetSession() != nil {
		if cur.GetForgetSession() == nil || cur.GetForgetSession().GetSessionId() != next.GetForgetSession().GetSessionId() {
			return false, storage.ErrNodeConflict
		}
		return false, nil
	}
	if cur.GetInvoke() == nil || next.GetInvoke() == nil {
		return false, storage.ErrNodeConflict
	}
	cd := cur.GetInvoke().GetDispatch()
	nd := next.GetInvoke().GetDispatch()
	if cd != nil || nd != nil {
		if cd == nil || nd == nil {
			return false, storage.ErrNodeConflict
		}
		if cd.GetCommand().GetSessionId() != nd.GetCommand().GetSessionId() ||
			cd.GetRequest().GetEffectId() != nd.GetRequest().GetEffectId() ||
			cd.GetRequest().GetParamsSha256() != nd.GetRequest().GetParamsSha256() ||
			cd.GetCommand().GetProjectionSha256() != nd.GetCommand().GetProjectionSha256() {
			return false, storage.ErrNodeConflict
		}
		if nd.GetRequest().GetDispatchEpoch() != cd.GetRequest().GetDispatchEpoch() {
			return nd.GetRequest().GetDispatchEpoch() > cd.GetRequest().GetDispatchEpoch(), nil
		}
		if nd.GetRequest().GetDeliveryNo() != cd.GetRequest().GetDeliveryNo() {
			return nd.GetRequest().GetDeliveryNo() > cd.GetRequest().GetDeliveryNo(), nil
		}
		return false, nil
	}
	return next.GetInvoke().GetDeadline().AsTime().After(cur.GetInvoke().GetDeadline().AsTime()), nil
}

func (in nodeInbox) Remove(ctx context.Context, endUser, nodeID, callID string) error {
	return in.remove(ctx, endUser, nodeID, callID, false)
}

func (in nodeInbox) RemoveAndDropEmptyVersion(ctx context.Context, endUser, nodeID, callID string) error {
	return in.remove(ctx, endUser, nodeID, callID, true)
}

func (in nodeInbox) remove(ctx context.Context, endUser, nodeID, callID string, dropEmpty bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	k := nodeKey{endUser: endUser, nodeID: nodeID}
	in.e.mu.Lock()
	defer in.e.mu.Unlock()
	b := in.e.inbox[k]
	if b == nil {
		return nil
	}
	if err := in.e.persistLocked(walOpAckInbox, walAckInbox{EndUser: endUser, NodeID: nodeID, CallID: callID, DropEmpty: dropEmpty}); err != nil {
		return err
	}
	b.items = slices.DeleteFunc(b.items, func(r inboxRow) bool { return r.callID == callID })
	if dropEmpty && len(b.items) == 0 {
		delete(in.e.inbox, k)
	} else {
		b.version++
	}
	in.notifyLocked(k)
	return nil
}

func (in nodeInbox) PendingItems(ctx context.Context, endUser, nodeID string) ([]*v1.InboxItem, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	k := nodeKey{endUser: endUser, nodeID: nodeID}
	in.e.mu.Lock()
	defer in.e.mu.Unlock()
	b := in.e.inbox[k]
	if b == nil {
		return nil, 0, nil
	}
	out := make([]*v1.InboxItem, len(b.items))
	for i, r := range b.items {
		item, err := v1.DecodeInboxItemProto(r.payload)
		if err != nil {
			return nil, 0, err
		}
		out[i] = item
	}
	return out, b.version, nil
}

func (in nodeInbox) Pending(ctx context.Context, endUser, nodeID string) ([]*v1.DispatchInvoke, uint64, error) {
	items, ver, err := in.PendingItems(ctx, endUser, nodeID)
	if err != nil {
		return nil, 0, err
	}
	var out []*v1.DispatchInvoke
	for _, it := range items {
		inv := it.GetInvoke()
		if inv == nil || inv.GetDispatch() != nil {
			return nil, 0, storage.ErrNodeUnsupportedPayload
		}
		out = append(out, inv)
	}
	return out, ver, nil
}

func (in nodeInbox) Wait(ctx context.Context, endUser, nodeID string, version uint64) error {
	k := nodeKey{endUser: endUser, nodeID: nodeID}
	in.e.mu.Lock()
	if b := in.e.inbox[k]; b != nil && b.version > version {
		in.e.mu.Unlock()
		return nil
	}
	w := in.e.inboxWaiters[k]
	if w == nil {
		w = &inboxWaiters{changed: make(chan struct{})}
		in.e.inboxWaiters[k] = w
	}
	w.count++
	ch := w.changed
	in.e.mu.Unlock()
	defer func() {
		in.e.mu.Lock()
		w.count--
		if w.count == 0 && in.e.inboxWaiters[k] == w {
			delete(in.e.inboxWaiters, k)
		}
		in.e.mu.Unlock()
	}()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (in nodeInbox) RemoveSession(ctx context.Context, endUser, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	in.e.mu.Lock()
	defer in.e.mu.Unlock()
	if err := in.e.persistLocked(walOpRemoveInboxSession, walRemoveInboxSession{EndUser: endUser, SessionID: sessionID}); err != nil {
		return err
	}
	in.e.applyRemoveInboxSessionLocked(endUser, sessionID)
	return nil
}

func (e *Engine) applyRemoveInboxSessionLocked(endUser, sessionID string) {
	sandboxID := "sbx_" + sessionID
	for k, b := range e.inbox {
		if endUser != "" && k.endUser != endUser {
			continue
		}
		if k.nodeID == sandboxID {
			delete(e.inbox, k)
			if w := e.inboxWaiters[k]; w != nil {
				close(w.changed)
				w.changed = make(chan struct{})
			}
			continue
		}
		before := len(b.items)
		b.items = slices.DeleteFunc(b.items, func(r inboxRow) bool { return r.sessionID == sessionID })
		if len(b.items) != before {
			b.version++
			if w := e.inboxWaiters[k]; w != nil {
				close(w.changed)
				w.changed = make(chan struct{})
			}
		}
	}
}

// HasSandboxInbox reports whether a sandbox inbox exists for sessionID.
func (in nodeInbox) HasSandboxInbox(_ context.Context, sessionID string) (bool, error) {
	in.e.mu.Lock()
	defer in.e.mu.Unlock()
	sandboxID := "sbx_" + sessionID
	for k, b := range in.e.inbox {
		if k.nodeID == sandboxID && len(b.items) > 0 {
			return true, nil
		}
	}
	return false, nil
}

// HasEndUser reports whether any inbox item remains for endUser.
func (in nodeInbox) HasEndUser(_ context.Context, endUser string) (bool, error) {
	in.e.mu.Lock()
	defer in.e.mu.Unlock()
	for k, b := range in.e.inbox {
		if k.endUser == endUser && len(b.items) > 0 {
			return true, nil
		}
	}
	return false, nil
}
