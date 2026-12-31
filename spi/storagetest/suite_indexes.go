package storagetest

import (
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func testSessionIndex(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.Index == nil {
		t.Fatal("storagetest: CoreStores.Index is required")
	}
	ctx := t.Context()
	now := h.now()
	sid1 := h.sessionID("idx1")
	sid2 := h.sessionID("idx2")

	rec1 := &storage.SessionRecord{
		ID:           sid1,
		BusinessLine: "acme",
		EndUser:      "alice",
		TargetID:     "helper",
		CreatedAt:    now,
		LastInputAt:  now,
		DeleteAt:     now.Add(2 * time.Hour),
	}
	inserted, err := core.Index.Put(ctx, rec1)
	if err != nil || !inserted {
		t.Fatalf("Put(sid1) = (%v, %v), want (true, nil)", inserted, err)
	}
	// Idempotent duplicate Put must return inserted=false.
	inserted, err = core.Index.Put(ctx, rec1)
	if err != nil || inserted {
		t.Fatalf("duplicate Put(sid1) = (%v, %v), want (false, nil)", inserted, err)
	}
	rec2 := &storage.SessionRecord{
		ID:             sid2,
		BusinessLine:   "acme",
		EndUser:        "alice",
		TargetID:       "helper",
		CreatedAt:      now.Add(time.Minute),
		LastInputAt:    now.Add(time.Minute),
		HiddenFromList: true,
	}
	if inserted, err := core.Index.Put(ctx, rec2); err != nil || !inserted {
		t.Fatalf("Put(sid2) = (%v, %v), want (true, nil)", inserted, err)
	}

	got, err := core.Index.LookupSession(ctx, sid1)
	if err != nil || got.EndUser != "alice" || got.BusinessLine != "acme" {
		t.Fatalf("LookupSession(sid1) = (%+v, %v)", got, err)
	}
	if err := core.Index.Touch(ctx, "alice", sid1, now.Add(5*time.Minute)); err != nil {
		t.Fatalf("Touch: %v", err)
	}
	list, _, err := core.Index.List(ctx, "acme", "alice", "", 10)
	if err != nil || len(list) != 1 || list[0].ID != sid1 {
		t.Fatalf("List visible = (%+v, %v), want only sid1", list, err)
	}
	allStable, _, err := core.Index.ListStable(ctx, "acme", "alice", "", 10)
	if err != nil || len(allStable) != 2 {
		t.Fatalf("ListStable = (%d, %v), want 2", len(allStable), err)
	}
	due, err := core.Index.DueBefore(ctx, "acme", now.Add(3*time.Hour), 10)
	if err != nil || len(due) != 1 || due[0] != sid1 {
		t.Fatalf("DueBefore = (%v, %v), want [%s]", due, err, sid1)
	}
	if err := core.Index.MarkClosed(ctx, "alice", sid1, now.Add(10*time.Minute)); err != nil {
		t.Fatalf("MarkClosed: %v", err)
	}
	closed, err := core.Index.ClosedBefore(ctx, "acme", storage.AgentFilter{}, now.Add(15*time.Minute), 10)
	if err != nil || len(closed) != 1 || closed[0] != sid1 {
		t.Fatalf("ClosedBefore = (%v, %v), want [%s]", closed, err, sid1)
	}
	if err := core.Index.Delete(ctx, "alice", sid1); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := core.Index.Get(ctx, "alice", sid1); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("Get after Delete = %v, want ErrNotFound", err)
	}
}

func testArtifactMeta(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.ArtifactMeta == nil {
		t.Fatal("storagetest: CoreStores.ArtifactMeta is required")
	}
	ctx := t.Context()
	now := h.now()
	sid := h.sessionID("art")
	aid := h.childID("art", sid, "a1")

	m := &storage.ArtifactMeta{
		ID:        aid,
		SessionID: sid,
		Name:      "report.txt",
		MimeType:  "text/plain",
		Size:      42,
		SHA256:    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		CreatedAt: now,
	}
	if err := core.ArtifactMeta.Create(ctx, m); err != nil {
		t.Fatalf("ArtifactMeta.Create: %v", err)
	}
	got, err := core.ArtifactMeta.Get(ctx, sid, aid)
	if err != nil || got.Name != "report.txt" || got.Size != 42 {
		t.Fatalf("ArtifactMeta.Get = (%+v, %v)", got, err)
	}
	looked, err := core.ArtifactMeta.Lookup(ctx, aid)
	if err != nil || looked.SessionID != sid {
		t.Fatalf("ArtifactMeta.Lookup = (%+v, %v)", looked, err)
	}
	list, err := core.ArtifactMeta.List(ctx, sid)
	if err != nil || len(list) != 1 {
		t.Fatalf("ArtifactMeta.List = (%d, %v), want 1", len(list), err)
	}
	if err := core.ArtifactMeta.BlockSession(ctx, sid, now.Add(time.Minute)); err != nil {
		t.Fatalf("ArtifactMeta.BlockSession: %v", err)
	}
	blocked, err := core.ArtifactMeta.Get(ctx, sid, aid)
	if err != nil || blocked.BlockedAt.IsZero() {
		t.Fatalf("expected BlockedAt set after BlockSession, got %+v err=%v", blocked, err)
	}
	if err := core.ArtifactMeta.Delete(ctx, sid, aid); err != nil {
		t.Fatalf("ArtifactMeta.Delete: %v", err)
	}
	if _, err := core.ArtifactMeta.Get(ctx, sid, aid); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("Get after Delete = %v, want ErrNotFound", err)
	}
}

func testSnapshotCache(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.Snapshots == nil {
		t.Skip("backend does not expose optional SnapshotStore")
	}
	ctx := t.Context()
	sid := h.sessionID("snap")

	if got, err := core.Snapshots.Get(ctx, sid); err != nil || got != nil {
		t.Fatalf("empty Snapshots.Get = (%v, %v), want (nil, nil)", got, err)
	}
	if err := core.Snapshots.Put(ctx, &v1.SessionSnapshot{Version: 62, SessionId: sid, Seq: 5, Created: &v1.SessionCreated{BusinessLine: "acme", EndUser: "u1"}}); err != nil {
		t.Fatalf("Snapshots.Put(5): %v", err)
	}
	got, err := core.Snapshots.Get(ctx, sid)
	if err != nil || got == nil || got.GetSeq() != 5 {
		t.Fatalf("Snapshots.Get = (%+v, %v), want seq=5", got, err)
	}
	// Monotonicity: stale seq must not overwrite newer snapshot.
	if err := core.Snapshots.Put(ctx, &v1.SessionSnapshot{Version: 62, SessionId: sid, Seq: 2, Created: &v1.SessionCreated{BusinessLine: "acme", EndUser: "u1"}}); err != nil {
		t.Fatalf("Snapshots.Put(2): %v", err)
	}
	got, err = core.Snapshots.Get(ctx, sid)
	if err != nil || got == nil || got.GetSeq() != 5 {
		t.Fatalf("stale snapshot overwrote seq=5: got %+v err=%v", got, err)
	}
	if err := core.Snapshots.Delete(ctx, sid); err != nil {
		t.Fatalf("Snapshots.Delete: %v", err)
	}
}

func testDeletionLifecycle(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	dl := core.Deletions
	ctx := t.Context()
	now := h.now()
	sid := h.sessionID("dl")

	marked, err := dl.Mark(ctx, &storage.SessionTombstone{
		SessionID:    sid,
		BusinessLine: "acme",
		Reason:       "erasure",
		RequestID:    "req-1",
		RequestedAt:  now,
	})
	if err != nil || !marked {
		t.Fatalf("Mark = (%v, %v), want (true, nil)", marked, err)
	}
	got, err := dl.Get(ctx, sid)
	if err != nil || got.Reason != "erasure" || got.RequestID != "req-1" {
		t.Fatalf("Get = (%+v, %v)", got, err)
	}
	pending, err := dl.Pending(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0] != sid {
		t.Fatalf("Pending = (%v, %v), want [%s]", pending, err, sid)
	}
	if err := dl.Complete(ctx, sid, now.Add(time.Minute)); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	pending, err = dl.Pending(ctx, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("Pending after complete = (%v, %v), want empty", pending, err)
	}

	eu, err := dl.MarkEndUser(ctx, &storage.EndUserTombstone{
		BusinessLine: "acme",
		EndUser:      "alice",
		RequestID:    "req-eu-1",
		RequestedAt:  now,
	})
	if err != nil || eu.RequestID != "req-eu-1" {
		t.Fatalf("MarkEndUser = (%+v, %v)", eu, err)
	}
	if err := dl.AddEndUserSessions(ctx, eu, []string{sid}); err != nil {
		t.Fatalf("AddEndUserSessions: %v", err)
	}
	if err := dl.SealEndUser(ctx, eu); err != nil {
		t.Fatalf("SealEndUser: %v", err)
	}
	euLoaded, err := dl.GetEndUser(ctx, "acme", "alice")
	if err != nil || !euLoaded.Sealed || len(euLoaded.Sessions) != 1 {
		t.Fatalf("GetEndUser = (%+v, %v)", euLoaded, err)
	}
	if err := dl.CompleteEndUser(ctx, euLoaded, now.Add(time.Minute), now.Add(2*time.Minute)); err != nil {
		t.Fatalf("CompleteEndUser: %v", err)
	}
	if err := dl.PruneEndUsers(ctx, now.Add(3*time.Minute), 10, nil); err != nil {
		t.Fatalf("PruneEndUsers: %v", err)
	}
	if _, err := dl.GetEndUser(ctx, "acme", "alice"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("GetEndUser after prune = %v, want ErrNotFound", err)
	}
}

func testNodeDirectoryAndInbox(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.Nodes == nil || core.Inbox == nil {
		t.Skip("backend does not provide NodeDirectory/NodeInbox")
	}
	ctx := t.Context()
	scope := storage.NodeScope{BusinessLine: "acme", EndUser: "alice"}

	label1, gen1, err := core.Nodes.Register(ctx, storage.NodeInfo{
		NodeID:  "node-1",
		Scope:   scope,
		Label:   "laptop",
		Kind:    "desktop",
		HostApp: "cli",
		Capabilities: []*v1.CapabilitySpec{
			{Name: "clipboard.read", Description: "read clipboard"},
		},
	})
	if err != nil || label1 != "laptop" || gen1 == 0 {
		t.Fatalf("Register node-1 = (%q, %d, %v)", label1, gen1, err)
	}
	label2, gen2, err := core.Nodes.Register(ctx, storage.NodeInfo{
		NodeID: "node-2",
		Scope:  scope,
		Label:  "laptop",
	})
	if err != nil || label2 == label1 || gen2 == 0 {
		t.Fatalf("Register duplicate label node-2 = (%q, %d, %v)", label2, gen2, err)
	}

	// Re-register node-1 with newer generation; stale SetOffline(gen1) must be ignored.
	_, gen1New, err := core.Nodes.Register(ctx, storage.NodeInfo{NodeID: "node-1", Scope: scope, Label: "laptop"})
	if err != nil || gen1New <= gen1 {
		t.Fatalf("re-Register node-1 = (%d, %v)", gen1New, err)
	}
	if err := core.Nodes.SetOffline(ctx, scope.EndUser, "node-1", gen1); err != nil {
		t.Fatalf("stale SetOffline: %v", err)
	}
	info, err := core.Nodes.Get(ctx, scope.EndUser, "node-1")
	if err != nil || !info.Online {
		t.Fatalf("expected node-1 still online after stale SetOffline, got (%+v, %v)", info, err)
	}
	if err := core.Nodes.SetOffline(ctx, scope.EndUser, "node-1", gen1New); err != nil {
		t.Fatalf("current SetOffline: %v", err)
	}
	info, err = core.Nodes.Get(ctx, scope.EndUser, "node-1")
	if err != nil || info.Online {
		t.Fatalf("expected node-1 offline, got (%+v, %v)", info, err)
	}

	list, err := core.Nodes.List(ctx, scope)
	if err != nil || len(list) != 2 {
		t.Fatalf("List = (%d, %v), want 2", len(list), err)
	}

	// Inbox put, pending, remove, and session cleanup.
	sid := h.sessionID("nodeinbox")
	inv := &v1.DispatchInvoke{CallId: "call-1", SessionId: sid, ExecId: "exec-1", Capability: "clipboard.read"}
	if err := core.Inbox.Put(ctx, scope.EndUser, "node-1", inv); err != nil {
		t.Fatalf("Inbox.Put: %v", err)
	}
	items, ver, err := core.Inbox.PendingItems(ctx, scope.EndUser, "node-1")
	if err != nil || len(items) != 1 || ver == 0 {
		t.Fatalf("PendingItems = (%d, %d, %v)", len(items), ver, err)
	}
	if err := core.Inbox.RemoveSession(ctx, scope.EndUser, sid); err != nil {
		t.Fatalf("RemoveSession: %v", err)
	}
	items, _, err = core.Inbox.PendingItems(ctx, scope.EndUser, "node-1")
	if err != nil || len(items) != 0 {
		t.Fatalf("PendingItems after RemoveSession = (%d, %v)", len(items), err)
	}

	deleted, err := core.Nodes.DeleteScope(ctx, scope)
	if err != nil || len(deleted) != 2 {
		t.Fatalf("DeleteScope = (%v, %v), want 2 nodes", deleted, err)
	}
	if _, err := core.Nodes.Get(ctx, scope.EndUser, "node-1"); !errors.Is(err, storage.ErrNodeNotFound) {
		t.Fatalf("Get after DeleteScope = %v, want ErrNodeNotFound", err)
	}
}
