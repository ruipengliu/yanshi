package storagetest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func testSessionIndex(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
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
	list, _, err := core.Index.List(ctx, storage.SessionListQuery{
		BusinessLine: "acme",
		EndUser:      "alice",
		Limit:        10,
	})
	if err != nil || len(list) != 1 || list[0].ID != sid1 {
		t.Fatalf("List visible = (%+v, %v), want only sid1", list, err)
	}
	allStable, _, err := core.Index.List(ctx, storage.SessionListQuery{
		BusinessLine:  "acme",
		EndUser:       "alice",
		Limit:         10,
		OrderByID:     true,
		IncludeHidden: true,
	})
	if err != nil || len(allStable) != 2 {
		t.Fatalf("List(OrderByID, IncludeHidden) = (%d, %v), want 2", len(allStable), err)
	}
	visibleStable, _, err := core.Index.List(ctx, storage.SessionListQuery{
		BusinessLine: "acme",
		EndUser:      "alice",
		Limit:        10,
		OrderByID:    true,
	})
	if err != nil || len(visibleStable) != 1 || visibleStable[0].ID != sid1 {
		t.Fatalf("List(OrderByID, visible) = (%+v, %v), want only sid1", visibleStable, err)
	}
	idle, err := core.Index.IdleBefore(ctx, "acme", storage.TargetFilter{}, now.Add(10*time.Minute), "", 10)
	if err != nil || len(idle) != 2 {
		t.Fatalf("IdleBefore = (%v, %v), want 2", idle, err)
	}
	idleAfter, err := core.Index.IdleBefore(ctx, "acme", storage.TargetFilter{}, now.Add(10*time.Minute), idle[0], 10)
	if err != nil || len(idleAfter) != 1 || idleAfter[0] != idle[1] {
		t.Fatalf("IdleBefore(afterID=%s) = (%v, %v), want [%s]", idle[0], idleAfter, err, idle[1])
	}
	due, err := core.Index.DueBefore(ctx, "acme", now.Add(3*time.Hour), "", 10)
	if err != nil || len(due) != 1 || due[0] != sid1 {
		t.Fatalf("DueBefore = (%v, %v), want [%s]", due, err, sid1)
	}
	if err := core.Index.MarkClosed(ctx, "alice", sid1, now.Add(10*time.Minute)); err != nil {
		t.Fatalf("MarkClosed: %v", err)
	}
	closed, err := core.Index.ClosedBefore(ctx, "acme", storage.TargetFilter{}, now.Add(15*time.Minute), "", 10)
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
	ctx := t.Context()
	now := h.now()
	sid := h.sessionID("art")
	aid := h.childID("art", sid, "a1")

	m := &storage.ArtifactMeta{
		ID:               aid,
		SessionID:        sid,
		Name:             "report.txt",
		MimeType:         "text/plain",
		Size:             42,
		SHA256:           "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		CreatedAt:        now,
		SourceSessionID:  "ses_src",
		SourceArtifactID: "art_src",
		SourceEffectID:   "eff_src",
	}
	if err := core.ArtifactMeta.Create(ctx, m); err != nil {
		t.Fatalf("ArtifactMeta.Create: %v", err)
	}
	got, err := core.ArtifactMeta.Get(ctx, sid, aid)
	if err != nil || got.Name != "report.txt" || got.Size != 42 ||
		got.SourceSessionID != "ses_src" || got.SourceArtifactID != "art_src" || got.SourceEffectID != "eff_src" {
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
	pending, err := dl.Pending(ctx, "", 10)
	if err != nil || len(pending) != 1 || pending[0] != sid {
		t.Fatalf("Pending = (%v, %v), want [%s]", pending, err, sid)
	}
	pendingAfter, err := dl.Pending(ctx, sid, 10)
	if err != nil || len(pendingAfter) != 0 {
		t.Fatalf("Pending(afterID=sid) = (%v, %v), want empty", pendingAfter, err)
	}
	if err := dl.Complete(ctx, sid, now.Add(time.Minute)); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	pending, err = dl.Pending(ctx, "", 10)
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
	if err := core.Inbox.PutItem(ctx, scope.EndUser, "node-1", &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: inv}}); err != nil {
		t.Fatalf("Inbox.PutItem: %v", err)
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
	// Remove on an unregistered node must drop empty inbox version record (zero end-user residue).
	forget := &v1.InboxItem{Item: &v1.InboxItem_ForgetSession{ForgetSession: &v1.ForgetSession{
		CallId: "forget-1", SessionId: sid,
	}}}
	if err := core.Inbox.PutItem(ctx, scope.EndUser, "node-1", forget); err != nil {
		t.Fatalf("PutItem ForgetSession: %v", err)
	}
	if err := core.Inbox.Remove(ctx, scope.EndUser, "node-1", "forget-1"); err != nil {
		t.Fatalf("Remove ForgetSession: %v", err)
	}
	items, ver, err = core.Inbox.PendingItems(ctx, scope.EndUser, "node-1")
	if err != nil || len(items) != 0 || ver != 0 {
		t.Fatalf("PendingItems after unregistered Remove = (%d, ver=%d, %v), want (0, 0, nil)", len(items), ver, err)
	}
}

func testInputIndex(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.InputIndex == nil {
		t.Skip("backend does not provide InputIndexStore")
	}
	ctx := t.Context()
	sid := h.sessionID("inidx")
	ev1 := &v1.Event{
		Id:        "e1",
		SessionId: sid,
		Seq:       1,
		Payload:   &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"}},
	}
	ev2 := &v1.Event{
		Id:        "e2",
		SessionId: sid,
		Seq:       2,
		Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId:  "exec-1",
			InputId: "in-1",
		}},
	}
	if err := core.InputIndex.BackfillPage(ctx, sid, 0, []*v1.Event{ev1, ev2}); err != nil {
		t.Fatalf("BackfillPage: %v", err)
	}
	// Querying past watermark returns ErrNotReady.
	if _, err := core.InputIndex.Lookup(ctx, sid, "in-1", 3); !errors.Is(err, storage.ErrNotReady) {
		t.Fatalf("Lookup past watermark err = %v, want ErrNotReady", err)
	}
	hits, err := core.InputIndex.Lookup(ctx, sid, "in-1", 2)
	if err != nil || len(hits) != 1 || hits[0].ExecID != "exec-1" || hits[0].AcceptedSeq != 2 || hits[0].CausalRootSeq != 2 {
		t.Fatalf("Lookup(in-1) = (%+v, %v)", hits, err)
	}
	wm, err := core.InputIndex.Watermark(ctx, sid)
	if err != nil || wm != 2 {
		t.Fatalf("Watermark = (%d, %v), want (2, nil)", wm, err)
	}
	// Non-contiguous backfill rejects with ErrGap.
	if err := core.InputIndex.BackfillPage(ctx, sid, 5, []*v1.Event{{Id: "e6", SessionId: sid, Seq: 6}}); !errors.Is(err, storage.ErrGap) {
		t.Fatalf("gapped BackfillPage err = %v, want ErrGap", err)
	}
	if has, err := core.InputIndex.HasSession(ctx, sid); err != nil || !has {
		t.Fatalf("HasSession = (%v, %v), want (true, nil)", has, err)
	}
	if err := core.InputIndex.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if has, err := core.InputIndex.HasSession(ctx, sid); err != nil || has {
		t.Fatalf("HasSession after delete = (%v, %v), want (false, nil)", has, err)
	}
}

func testInteractionIndex(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.Interactions == nil {
		t.Skip("backend does not provide InteractionIndexStore")
	}
	ctx := t.Context()
	sid := h.sessionID("intidx")
	events := []*v1.Event{
		{Id: "e1", SessionId: sid, Seq: 1, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"}}},
		{Id: "e2", SessionId: sid, Seq: 2, Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec-1"}}},
		{Id: "e3", SessionId: sid, Seq: 3, Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "int-1", AdapterId: "interaction", CapabilityVersion: "1",
			Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
			Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{
				ExecId: "exec-1", Kind: "form", Version: 1, ResponderScope: []string{"alice"},
			}},
		}}},
		{Id: "e4", SessionId: sid, Seq: 4, Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "int-1", FactId: "resp-1", ReceiverReceiptId: "resp-1",
			EvidenceSha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Kind:           v1.EffectKind_EFFECT_KIND_INTERACTION, InteractionVersion: 1,
			OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}},
	}
	if err := core.Interactions.BackfillPage(ctx, sid, 0, events); err != nil {
		t.Fatalf("BackfillPage: %v", err)
	}
	if wm, err := core.Interactions.Watermark(ctx, sid); err != nil || wm != 4 {
		t.Fatalf("Watermark = (%d, %v), want (4, nil)", wm, err)
	}
	// Historical read at seq=3 must hide seq=4 response.
	at3, err := core.Interactions.Lookup(ctx, sid, "int-1", 3)
	if err != nil || at3.OpenedSeq != 3 || at3.RespondedSeq != 0 {
		t.Fatalf("Lookup(through=3) = (%+v, %v)", at3, err)
	}
	at4, err := core.Interactions.Lookup(ctx, sid, "int-1", 4)
	if err != nil || at4.RespondedSeq != 4 || at4.ResponseID != "resp-1" {
		t.Fatalf("Lookup(through=4) = (%+v, %v)", at4, err)
	}
	if err := core.Interactions.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if has, err := core.Interactions.HasSession(ctx, sid); err != nil || has {
		t.Fatalf("HasSession after delete = (%v, %v), want (false, nil)", has, err)
	}
}

func testJanitorQueue(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.JanitorQueue == nil {
		t.Skip("backend does not provide optional JanitorQueue")
	}
	ctx := t.Context()
	sid := h.sessionID("janq")
	if err := core.JanitorQueue.Enqueue(ctx, sid, storage.WorkClass{BusinessLine: "acme", Priority: storage.PriorityBackground}); err != nil {
		t.Fatalf("JanitorQueue.Enqueue: %v", err)
	}
	lease, err := core.JanitorQueue.Claim(ctx, "jan-1", 10*time.Second, storage.WorkPool{SessionID: sid})
	if err != nil || lease.SessionID != sid {
		t.Fatalf("JanitorQueue.Claim = (%+v, %v)", lease, err)
	}
	if err := core.JanitorQueue.Release(ctx, lease, true); err != nil {
		t.Fatalf("JanitorQueue.Release: %v", err)
	}
}

func waitSafeArchiveThrough(t *testing.T, ledger storage.ArchiveStore, sid string, want uint64) (storage.ArchiveManifest, bool) {
	t.Helper()
	// Under shared PostgreSQL instances (parallel test packages), pg_snapshot_xmin may
	// briefly trail a just-committed xid8 until unrelated transactions finish.
	deadline := time.Now().Add(5 * time.Second)
	for {
		m, ok, err := ledger.GetManifest(t.Context(), sid)
		if err != nil {
			t.Fatalf("GetManifest(%s): %v", sid, err)
		}
		if m.SafeThroughSeq >= want || time.Now().After(deadline) {
			return m, ok
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func testArchiveStore(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.Archives == nil {
		t.Skip("backend does not provide optional ArchiveStore")
	}
	ctx := t.Context()
	now := h.now().UTC().Truncate(time.Microsecond)
	ledger := core.Archives

	sid := h.sessionID("arch")
	scope := storage.Scope{SessionID: sid, BusinessLine: "acme", EndUser: "alice"}
	if _, err := appendEvents(ctx, core.SessionTx, scope, 0, nil, nil, sessionCreatedEvent("acme", "alice"), outputEvent("e1"), outputEvent("e2")); err != nil {
		t.Fatalf("seed log: %v", err)
	}

	// Before any segment is committed, GetSegments returns empty and GetManifest returns ok=false
	// while still reporting SessionID and SafeThroughSeq.
	if segs, err := ledger.GetSegments(ctx, sid); err != nil || len(segs) != 0 {
		t.Fatalf("initial GetSegments = (%+v, %v), want empty", segs, err)
	}
	initial, ok := waitSafeArchiveThrough(t, ledger, sid, 3)
	if ok || initial.SessionID != sid || initial.SafeThroughSeq != 3 || len(initial.Segments) != 0 {
		t.Fatalf("initial GetManifest = (%+v, %v), want ok=false safe=3", initial, ok)
	}

	k1 := "archives/test/seg-1-2.yseg"
	k2 := "archives/test/seg-3-3.yseg"
	kBadGap := "archives/test/seg-gap.yseg"
	kBadOverlap := "archives/test/seg-overlap.yseg"
	kStale := "archives/test/seg-stale.yseg"

	if err := ledger.StageArchiveObject(ctx, sid, k1, now, now.Add(15*time.Minute)); err != nil {
		t.Fatalf("StageArchiveObject k1: %v", err)
	}
	if err := ledger.StageArchiveObject(ctx, sid, kStale, now, now.Add(time.Minute)); err != nil {
		t.Fatalf("StageArchiveObject kStale: %v", err)
	}
	if err := ledger.StageArchiveObject(ctx, sid, kBadGap, now, now.Add(15*time.Minute)); err != nil {
		t.Fatalf("StageArchiveObject kBadGap: %v", err)
	}
	if err := ledger.StageArchiveObject(ctx, sid, kBadOverlap, now, now.Add(15*time.Minute)); err != nil {
		t.Fatalf("StageArchiveObject kBadOverlap: %v", err)
	}

	// Commit segment 1: [1..2] with anchor snapshot at seq=2.
	seg1 := storage.ArchiveSegment{
		FromSeq:   1,
		ToSeq:     2,
		BlobKey:   k1,
		SHA256:    strings.Repeat("b", 64),
		SizeBytes: 128,
		SealedAt:  now,
	}
	snap2 := &v1.SessionSnapshot{Version: 62, SessionId: sid, Seq: 2, Created: &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"}}
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, seg1, snap2); err != nil {
		t.Fatalf("CommitStagedArchiveAndPrune seg1: %v", err)
	}
	got, ok, err := ledger.GetManifest(ctx, sid)
	if err != nil || !ok || got.ArchivedThroughSeq != 2 || got.SafeThroughSeq != 3 || len(got.Segments) != 1 || got.Segments[0].BlobKey != k1 {
		t.Fatalf("GetManifest after seg1 = (%+v, %v, %v)", got, ok, err)
	}
	if segs, err := ledger.GetSegments(ctx, sid); err != nil || len(segs) != 1 || segs[0].BlobKey != k1 {
		t.Fatalf("GetSegments after seg1 = (%+v, %v), want [%s]", segs, err, k1)
	}
	if _, err := core.SessionTx.Transact(ctx, scope, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
		segs, err := view.ArchiveSegments(txCtx)
		if err != nil || len(segs) != 1 || segs[0].BlobKey != k1 {
			t.Fatalf("view.ArchiveSegments after seg1 = (%+v, %v), want [%s]", segs, err, k1)
		}
		return storage.SessionCommit{}, nil
	}); err != nil {
		t.Fatalf("Transact view.ArchiveSegments seg1: %v", err)
	}
	// Anchor event at seq=2 and tail event at seq=3 must remain readable.
	tail, err := core.Log.Read(ctx, sid, 1, 0)
	if err != nil || len(tail) != 2 || tail[0].GetSeq() != 2 || tail[1].GetSeq() != 3 {
		t.Fatalf("Read after seg1 prune = (%d, %v), want seqs [2, 3]", len(tail), err)
	}

	// Gap segment ([4..4] after [1..2]) and overlapping segment ([2..3] after [1..2]) must be rejected with ErrConflict.
	snap3 := &v1.SessionSnapshot{Version: 62, SessionId: sid, Seq: 3, Created: &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"}}
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 4, ToSeq: 4, BlobKey: kBadGap, SHA256: strings.Repeat("1", 64), SizeBytes: 32, SealedAt: now.Add(time.Second),
	}, snap3); !errors.Is(err, storage.ErrInvalid) && !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("gapped segment commit = %v, want ErrInvalid/ErrConflict", err)
	}
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 2, ToSeq: 3, BlobKey: kBadOverlap, SHA256: strings.Repeat("2", 64), SizeBytes: 64, SealedAt: now.Add(time.Second),
	}, snap3); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("overlapping segment commit = %v, want ErrConflict", err)
	}
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 4, ToSeq: 3, BlobKey: kBadGap, SHA256: strings.Repeat("3", 64), SizeBytes: 32, SealedAt: now.Add(time.Second),
	}, snap3); !errors.Is(err, storage.ErrInvalid) {
		t.Fatalf("inverted segment range commit = %v, want ErrInvalid", err)
	}
	// Cleanly add a 4th event so we can test a true in-range gap [4..4] against prevThrough=2 -> ErrConflict.
	if _, err := appendEvents(ctx, core.SessionTx, scope, 3, nil, nil, outputEvent("e3")); err != nil {
		t.Fatalf("append seq 4: %v", err)
	}
	snap4 := &v1.SessionSnapshot{Version: 62, SessionId: sid, Seq: 4, Created: &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"}}
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 4, ToSeq: 4, BlobKey: kBadGap, SHA256: strings.Repeat("4", 64), SizeBytes: 32, SealedAt: now.Add(time.Second),
	}, snap4); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("in-range gapped segment [4..4] commit = %v, want ErrConflict", err)
	}

	// Commit segment 2: [3..3] contiguous with [1..2]; BOTH seg1 (k1) and seg2 (k2) must remain Active.
	if err := ledger.StageArchiveObject(ctx, sid, k2, now.Add(time.Second), now.Add(15*time.Minute)); err != nil {
		t.Fatalf("StageArchiveObject k2: %v", err)
	}
	seg2 := storage.ArchiveSegment{
		FromSeq:   3,
		ToSeq:     3,
		BlobKey:   k2,
		SHA256:    strings.Repeat("d", 64),
		SizeBytes: 96,
		SealedAt:  now.Add(time.Second),
	}
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, seg2, snap3); err != nil {
		t.Fatalf("CommitStagedArchiveAndPrune seg2: %v", err)
	}
	got, ok, err = ledger.GetManifest(ctx, sid)
	if err != nil || !ok || got.ArchivedThroughSeq != 3 || len(got.Segments) != 2 ||
		got.Segments[0].FromSeq != 1 || got.Segments[0].ToSeq != 2 || got.Segments[0].BlobKey != k1 ||
		got.Segments[1].FromSeq != 3 || got.Segments[1].ToSeq != 3 || got.Segments[1].BlobKey != k2 {
		t.Fatalf("GetManifest after seg2 = (%+v, %v, %v)", got, ok, err)
	}
	if segs, err := ledger.GetSegments(ctx, sid); err != nil || len(segs) != 2 || segs[0].BlobKey != k1 || segs[1].BlobKey != k2 {
		t.Fatalf("GetSegments after seg2 = (%+v, %v), want [%s, %s]", segs, err, k1, k2)
	}
	if _, err := core.SessionTx.Transact(ctx, scope, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
		segs, err := view.ArchiveSegments(txCtx)
		if err != nil || len(segs) != 2 || segs[0].BlobKey != k1 || segs[1].BlobKey != k2 {
			t.Fatalf("view.ArchiveSegments after seg2 = (%+v, %v), want [%s, %s]", segs, err, k1, k2)
		}
		return storage.SessionCommit{}, nil
	}); err != nil {
		t.Fatalf("Transact view.ArchiveSegments seg2: %v", err)
	}
	// Anchor at seq=3 and live event seq=4 must remain readable.
	tail, err = core.Log.Read(ctx, sid, 2, 0)
	if err != nil || len(tail) != 2 || tail[0].GetSeq() != 3 || tail[1].GetSeq() != 4 {
		t.Fatalf("Read after seg2 prune = (%d, %v), want seqs [3, 4]", len(tail), err)
	}
	// Neither the older active segment (k1) nor the latest active segment (k2) may be deleted while active.
	if err := ledger.CompleteArchiveObjectDelete(ctx, k1); err != nil {
		t.Fatalf("CompleteArchiveObjectDelete active k1: %v", err)
	}
	if err := ledger.CompleteArchiveObjectDelete(ctx, k2); err != nil {
		t.Fatalf("CompleteArchiveObjectDelete active k2: %v", err)
	}
	if st, err := ledger.ArchiveObjectStats(ctx); err != nil || st.Active != 2 || st.Staging != 3 {
		t.Fatalf("ArchiveObjectStats after seg2 commit = (%+v, %v), want active=2 staging=3", st, err)
	}

	// Advance past kStale lease (2m): only kStale becomes obsolete & reclaimable; active k1 & k2 stay protected.
	reclaim, err := ledger.ReclaimableArchiveObjects(ctx, now.Add(2*time.Minute), 10)
	if err != nil || len(reclaim) != 1 || reclaim[0].BlobKey != kStale {
		t.Fatalf("ReclaimableArchiveObjects = (%+v, %v), want [kStale]", reclaim, err)
	}
	// Fenced kStale must be rejected Fail-Closed if a delayed commit arrives.
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 4, ToSeq: 4, BlobKey: kStale, SHA256: strings.Repeat("e", 64), SizeBytes: 64, SealedAt: now.Add(3 * time.Minute),
	}, snap4); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("CommitStagedArchiveAndPrune fenced kStale = %v, want ErrConflict", err)
	}
	if err := ledger.CompleteArchiveObjectDelete(ctx, kStale); err != nil {
		t.Fatalf("CompleteArchiveObjectDelete kStale: %v", err)
	}
	// ABA protection: even after kStale's ledger row has been fully deleted by reconciliation,
	// CommitStagedArchiveAndPrune must fail closed with ErrConflict rather than activating a reclaimed blob.
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 4, ToSeq: 4, BlobKey: kStale, SHA256: strings.Repeat("e", 64), SizeBytes: 64, SealedAt: now.Add(3 * time.Minute),
	}, snap4); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("CommitStagedArchiveAndPrune after full reclaim (ABA) = %v, want ErrConflict", err)
	}

	// FenceSessionArchiveObjects transitions all remaining session objects (k1, k2, kBadGap, kBadOverlap) to obsolete.
	fenced, err := ledger.FenceSessionArchiveObjects(ctx, sid, now.Add(3*time.Minute))
	if err != nil || len(fenced) != 4 {
		t.Fatalf("FenceSessionArchiveObjects = (%+v, %v), want 4 fenced objects", fenced, err)
	}
	for _, obj := range fenced {
		if obj.State != storage.ArchiveObjectObsolete {
			t.Fatalf("expected obsolete state for %s, got %s", obj.BlobKey, obj.State)
		}
	}
	if err := ledger.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("DeleteSession sid: %v", err)
	}
	for _, obj := range fenced {
		if err := ledger.CompleteArchiveObjectDelete(ctx, obj.BlobKey); err != nil {
			t.Fatalf("CompleteArchiveObjectDelete %s: %v", obj.BlobKey, err)
		}
	}
	if has, err := ledger.HasSession(ctx, sid); err != nil || has {
		t.Fatalf("HasSession sid after full cleanup = (%v, %v), want (false, nil)", has, err)
	}
}

func testEndUserTombstoneAfterArchivePruneAndIndexDelete(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.Archives == nil || core.Index == nil || core.Snapshots == nil || core.Effects == nil {
		t.Skip("backend does not provide Archives, SessionIndex, Snapshots, and Effects")
	}
	ctx := t.Context()
	now := h.now().UTC().Truncate(time.Microsecond)

	sid := h.sessionID("eu_pruned")
	const bl, eu = "acme", "alice_pruned"
	scope := storage.Scope{SessionID: sid, BusinessLine: bl, EndUser: eu}

	if _, err := core.Index.Put(ctx, &storage.SessionRecord{
		ID:           sid,
		BusinessLine: bl,
		EndUser:      eu,
		TargetID:     "assistant",
		CreatedAt:    now,
		LastInputAt:  now,
	}); err != nil {
		t.Fatalf("Index.Put: %v", err)
	}
	if _, err := appendEvents(ctx, core.SessionTx, scope, 0, nil, nil, sessionCreatedEvent(bl, eu), outputEvent("e1"), outputEvent("e2")); err != nil {
		t.Fatalf("seed log: %v", err)
	}
	waitSafeArchiveThrough(t, core.Archives, sid, 2)

	k1 := "archives/eu_pruned/seg-1-2.yseg"
	k2 := "archives/eu_pruned/seg-3-3.yseg"
	k3 := "archives/eu_pruned/seg-post-tomb.yseg"
	if err := core.Archives.StageArchiveObject(ctx, sid, k1, now, now.Add(15*time.Minute)); err != nil {
		t.Fatalf("StageArchiveObject k1: %v", err)
	}
	if err := core.Archives.StageArchiveObject(ctx, sid, k2, now, now.Add(15*time.Minute)); err != nil {
		t.Fatalf("StageArchiveObject k2: %v", err)
	}
	seg1 := storage.ArchiveSegment{
		FromSeq:   1,
		ToSeq:     2,
		BlobKey:   k1,
		SHA256:    strings.Repeat("a", 64),
		SizeBytes: 128,
		SealedAt:  now,
	}
	snap2 := &v1.SessionSnapshot{
		Version:   62,
		SessionId: sid,
		Seq:       2,
		Created:   &v1.SessionCreated{BusinessLine: bl, EndUser: eu},
	}
	if err := core.Archives.CommitStagedArchiveAndPrune(ctx, sid, seg1, snap2); err != nil {
		t.Fatalf("CommitStagedArchiveAndPrune seg1: %v", err)
	}

	// Remove the sessions index row after seq=1 has been pruned, leaving only the hot snapshot as owner source.
	if err := core.Index.Delete(ctx, eu, sid); err != nil {
		t.Fatalf("Index.Delete: %v", err)
	}

	// Mark an EndUser tombstone without writing a per-session tombstone.
	if _, err := core.Deletions.MarkEndUser(ctx, &storage.EndUserTombstone{
		BusinessLine: bl,
		EndUser:      eu,
		RequestID:    "req-eu-pruned",
		RequestedAt:  now,
	}); err != nil {
		t.Fatalf("MarkEndUser: %v", err)
	}

	// 1. Snapshots.Put must not advance or resurrect the snapshot.
	snap3 := &v1.SessionSnapshot{
		Version:   62,
		SessionId: sid,
		Seq:       3,
		Created:   &v1.SessionCreated{BusinessLine: bl, EndUser: eu},
	}
	if err := core.Snapshots.Put(ctx, snap3); err != nil {
		t.Fatalf("Snapshots.Put under EndUser tombstone returned err: %v", err)
	}
	gotSnap, err := core.Snapshots.Get(ctx, sid)
	if err != nil {
		t.Fatalf("Snapshots.Get: %v", err)
	}
	if gotSnap.GetSeq() != 2 {
		t.Fatalf("Snapshots.Put advanced seq to %d under EndUser tombstone, want 2", gotSnap.GetSeq())
	}

	// 2. Archives.StageArchiveObject and CommitStagedArchiveAndPrune must fail closed with ErrGone.
	if err := core.Archives.StageArchiveObject(ctx, sid, k3, now, now.Add(15*time.Minute)); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("StageArchiveObject after EndUser tombstone = %v, want ErrGone", err)
	}
	seg2 := storage.ArchiveSegment{
		FromSeq:   3,
		ToSeq:     3,
		BlobKey:   k2,
		SHA256:    strings.Repeat("b", 64),
		SizeBytes: 64,
		SealedAt:  now.Add(time.Second),
	}
	if err := core.Archives.CommitStagedArchiveAndPrune(ctx, sid, seg2, snap3); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("CommitStagedArchiveAndPrune after EndUser tombstone = %v, want ErrGone", err)
	}

	// 3. Effects.Insert must fail closed with ErrGone.
	effID := h.childID("eff", sid, "eu_pruned")
	if err := core.Effects.Insert(ctx, storage.Effect{
		Key:                   storage.Key{SessionID: sid, EffectID: effID},
		ExecID:                "exec_eu_pruned",
		AdapterID:             "capability",
		CapabilityID:          "cap.send",
		CapabilityVersion:     "1",
		Recipient:             "rcpt",
		Resource:              "res",
		DispatchStage:         storage.EffectReady,
		OutcomeKnowledge:      storage.EffectPending,
		CancelDisposition:     storage.EffectCancelNone,
		ParamsSHA256:          strings.Repeat("c", 64),
		ProjectionSHA256:      strings.Repeat("d", 64),
		AuthorizationEpoch:    1,
		ReconcileUntil:        now.Add(time.Hour),
		CreatedAt:             now,
		UpdatedAt:             now,
		ParamsJSON:            `{}`,
		SafetyProjectionProto: "projection",
	}); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("Effects.Insert after EndUser tombstone = %v, want ErrGone", err)
	}

	// 4. Deletions.Blocked with session-only scope must detect the EndUser tombstone via snapshot owner fallback.
	if blocked, err := core.Deletions.Blocked(ctx, storage.Scope{SessionID: sid}); err != nil || !blocked {
		t.Fatalf("Deletions.Blocked(session-only) = (%v, %v), want (true, nil)", blocked, err)
	}
}

func testEndUserTombstoneSessionOnlyTx(t *testing.T, factory Factory) {
	for _, tc := range []struct {
		name        string
		deleteIndex bool
	}{
		{name: "with_index_row", deleteIndex: false},
		{name: "without_index_row", deleteIndex: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, core := openHarness(t, factory)
			if core.Index == nil || core.Effects == nil {
				t.Skip("backend does not provide SessionIndex and Effects")
			}
			ctx := t.Context()
			now := h.now().UTC().Truncate(time.Microsecond)
			sid := h.sessionID("eu_tx_" + tc.name)
			const bl = "acme"
			eu := "alice_" + tc.name
			fullScope := storage.Scope{SessionID: sid, BusinessLine: bl, EndUser: eu}
			sessionOnly := storage.Scope{SessionID: sid}

			if _, err := core.Index.Put(ctx, &storage.SessionRecord{
				ID: sid, BusinessLine: bl, EndUser: eu, TargetID: "assistant", CreatedAt: now, LastInputAt: now,
			}); err != nil {
				t.Fatalf("Index.Put: %v", err)
			}
			if _, err := appendEvents(ctx, core.SessionTx, fullScope, 0, nil, nil, sessionCreatedEvent(bl, eu)); err != nil {
				t.Fatalf("seed log: %v", err)
			}
			effID := h.childID("eff", sid, "ready")
			key := storage.Key{SessionID: sid, EffectID: effID}
			if err := core.Effects.Insert(ctx, storage.Effect{
				Key: key, ExecID: "exec_1", AdapterID: "output", CapabilityID: "output", CapabilityVersion: "1",
				Recipient: eu, Resource: "reply", DispatchStage: storage.EffectReady,
				OutcomeKnowledge: storage.EffectPending, CancelDisposition: storage.EffectCancelNone,
				ParamsSHA256: strings.Repeat("a", 64), ProjectionSHA256: strings.Repeat("b", 64),
				AuthorizationEpoch: 1, ReconcileUntil: now.Add(time.Hour),
				CreatedAt: now, UpdatedAt: now, ParamsJSON: `{}`, SafetyProjectionProto: "projection",
			}); err != nil {
				t.Fatalf("Effects.Insert: %v", err)
			}
			if tc.deleteIndex {
				if err := core.Index.Delete(ctx, eu, sid); err != nil {
					t.Fatalf("Index.Delete: %v", err)
				}
			}
			if _, err := core.Deletions.MarkEndUser(ctx, &storage.EndUserTombstone{
				BusinessLine: bl, EndUser: eu, RequestID: "req-" + tc.name, RequestedAt: now,
			}); err != nil {
				t.Fatalf("MarkEndUser: %v", err)
			}

			// 1. Empty commit after LoadProjection in session-only Transact must still detect EndUser tombstone.
			if _, err := core.SessionTx.Transact(ctx, sessionOnly, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
				if _, err := view.LoadProjection(txCtx, true, true); err != nil {
					return storage.SessionCommit{}, err
				}
				if blocked, err := view.Blocked(txCtx, storage.Scope{}); err != nil || !blocked {
					t.Errorf("view.Blocked(zero) after LoadProjection = (%v, %v), want (true, nil)", blocked, err)
				}
				return storage.SessionCommit{}, nil
			}); !errors.Is(err, storage.ErrGone) {
				t.Fatalf("empty Transact after LoadProjection = %v, want ErrGone", err)
			}

			// 2. Effect mutation commit after LoadProjection in session-only Transact must fail closed with ErrGone.
			if _, err := core.SessionTx.Transact(ctx, sessionOnly, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
				if _, err := view.LoadProjection(txCtx, true, true); err != nil {
					return storage.SessionCommit{}, err
				}
				return storage.SessionCommit{
					Effects: []storage.EffectMutation{{
						EffectID: effID,
						Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
							e.DispatchStage = storage.EffectDispatchStarted
							e.DeliveryNo = 1
							e.DispatchEpoch = 1
							e.DispatchedAt = now
							return nil
						},
					}},
				}, nil
			}); !errors.Is(err, storage.ErrGone) {
				t.Fatalf("effect update Transact after LoadProjection = %v, want ErrGone", err)
			}
			gotEff, err := core.Effects.Get(ctx, key)
			if err != nil || gotEff.DispatchStage != storage.EffectReady {
				t.Fatalf("effect mutated under EndUser tombstone: got=(%+v, %v), want Ready", gotEff, err)
			}
		})
	}
}
