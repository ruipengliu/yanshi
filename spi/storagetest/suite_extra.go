package storagetest

import (
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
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

	rec1 := storage.SessionRecord{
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
	rec2 := storage.SessionRecord{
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

	m := storage.ArtifactMeta{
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
	if err := core.Snapshots.Put(ctx, &v2.SessionSnapshot{Version: 62, SessionId: sid, Seq: 5, Created: &v2.SessionCreated{BusinessLine: "acme", EndUser: "u1"}}); err != nil {
		t.Fatalf("Snapshots.Put(5): %v", err)
	}
	got, err := core.Snapshots.Get(ctx, sid)
	if err != nil || got == nil || got.GetSeq() != 5 {
		t.Fatalf("Snapshots.Get = (%+v, %v), want seq=5", got, err)
	}
	// Monotonicity: stale seq must not overwrite newer snapshot.
	if err := core.Snapshots.Put(ctx, &v2.SessionSnapshot{Version: 62, SessionId: sid, Seq: 2, Created: &v2.SessionCreated{BusinessLine: "acme", EndUser: "u1"}}); err != nil {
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
	dl, ok := core.Deletions.(storage.DeletionLifecycle)
	if !ok {
		t.Skip("backend does not implement DeletionLifecycle")
	}
	ctx := t.Context()
	now := h.now()
	sid := h.sessionID("dl")

	marked, err := dl.MarkTombstone(ctx, storage.SessionTombstone{
		SessionID:    sid,
		BusinessLine: "acme",
		Reason:       "erasure",
		RequestID:    "req-1",
		RequestedAt:  now,
	})
	if err != nil || !marked {
		t.Fatalf("MarkTombstone = (%v, %v), want (true, nil)", marked, err)
	}
	got, err := dl.GetTombstone(ctx, sid)
	if err != nil || got.Reason != "erasure" || got.RequestID != "req-1" {
		t.Fatalf("GetTombstone = (%+v, %v)", got, err)
	}
	pending, err := dl.PendingDeletions(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0] != sid {
		t.Fatalf("PendingDeletions = (%v, %v), want [%s]", pending, err, sid)
	}
	if err := dl.CompleteDeletion(ctx, sid, now.Add(time.Minute)); err != nil {
		t.Fatalf("CompleteDeletion: %v", err)
	}
	pending, err = dl.PendingDeletions(ctx, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("PendingDeletions after complete = (%v, %v), want empty", pending, err)
	}

	eu, err := dl.MarkEndUser(ctx, storage.EndUserTombstone{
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

func testEffectLedgerBlobs(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ledger, ok := core.Effects.(storage.EffectLedgerStore)
	if !ok {
		t.Skip("backend does not implement EffectLedgerStore")
	}
	ctx := t.Context()
	now := h.now()
	sid := h.sessionID("effblob")
	eid := h.childID("eff", sid, "e1")

	blob := storage.EffectBlob{
		SessionID:       sid,
		EffectID:        eid,
		Outcome:         "pending",
		NextReconcileAt: now.Add(-time.Second),
		StateJSON:       []byte(`{"stage":"ready"}`),
	}
	if err := ledger.InsertEffectBlob(ctx, blob); err != nil {
		t.Fatalf("InsertEffectBlob: %v", err)
	}
	if err := ledger.InsertEffectBlob(ctx, blob); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("duplicate InsertEffectBlob = %v, want ErrConflict", err)
	}
	updated, err := ledger.UpdateEffectBlob(ctx, sid, eid, func(b *storage.EffectBlob) error {
		b.StateJSON = []byte(`{"stage":"dispatch_started"}`)
		b.Receipts = map[string][]byte{"rcpt-1": []byte(`{"ok":true}`)}
		return nil
	})
	if err != nil || string(updated.StateJSON) != `{"stage":"dispatch_started"}` || len(updated.Receipts) != 1 {
		t.Fatalf("UpdateEffectBlob = (%+v, %v)", updated, err)
	}
	claimed, err := ledger.ClaimDueEffects(ctx, now, now.Add(time.Minute), 10)
	if err != nil || len(claimed) != 1 || claimed[0].EffectID != eid {
		t.Fatalf("ClaimDueEffects = (%+v, %v)", claimed, err)
	}
	// Already leased: immediate second claim must return empty.
	claimed2, err := ledger.ClaimDueEffects(ctx, now, now.Add(time.Minute), 10)
	if err != nil || len(claimed2) != 0 {
		t.Fatalf("second ClaimDueEffects during lease = (%d, %v), want 0", len(claimed2), err)
	}
	if has, err := ledger.HasEffectSession(ctx, sid); err != nil || !has {
		t.Fatalf("HasEffectSession = (%v, %v), want (true, nil)", has, err)
	}
	if err := ledger.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if has, err := ledger.HasEffectSession(ctx, sid); err != nil || has {
		t.Fatalf("HasEffectSession after delete = (%v, %v), want (false, nil)", has, err)
	}
}
