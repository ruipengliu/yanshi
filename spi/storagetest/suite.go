// Package storagetest exports the official Yanshi StorageProvider conformance
// test suite. Any third-party or company-cloud database driver (MySQL, TiDB,
// OceanBase, distributed KV, etc.) can validate all kernel consistency
// invariants with a single test call:
//
//	func TestMyDriverConformance(t *testing.T) {
//	    storagetest.Run(t, myFactory)
//	}
//
// Invariants covered:
//   - EventLog monotonic seq & optimistic concurrency conflict rejection
//   - WakingLog atomic append+enqueue and admission bounds
//   - WorkQueue priority ordering, lease mutual exclusion, expiry takeover, park/release/remove
//   - Single-session ExecutionTx serialization & atomic rollback on failure
//   - Effects & ProposalReceipts persistence and cleanup
//   - Deletion tombstones blocking dirty writes (EventLogTombstone.tla)
//   - Outbox visibility, watermark cursor pagination, and epoch rotation (OutboxWatermark.tla)
//   - Multi-shard slot fencing when ShardFencer is provided (SlotReshardFence.tla)
//   - Isolated A2A ClaimStore replay protection and TTL pruning
package storagetest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// Harness provides a fresh isolated Backend and controllable clock for each
// conformance subtest.
type Harness struct {
	Backend storage.Backend
	// Advance advances the harness clock by d (used to test lease expiration
	// deterministically without wall-clock sleeps). If nil, expiry subtest is skipped.
	Advance func(d time.Duration)
	// Now returns the harness's current time; defaults to time.Now when nil.
	Now func() time.Time
	// NewSessionID generates a backend-compatible session ID (defaults to
	// Yanshi's slot-tagged format ses_v1_000_<n>).
	NewSessionID func(tag string) string
	// NewForSession generates a slot-compatible child ID (effect/proposal) for sessionID.
	NewForSession func(prefix, sessionID, tag string) string
}

// Factory constructs a fresh isolated Harness for each subtest.
type Factory func(t *testing.T) Harness

// Run executes the complete Yanshi storage conformance suite against factory.
func Run(t *testing.T, factory Factory) {
	t.Helper()
	t.Run("EventLogMonotonicAndConflict", func(t *testing.T) { testEventLog(t, factory) })
	t.Run("WakingLogAtomicAppendAndAdmission", func(t *testing.T) { testWakingLog(t, factory) })
	t.Run("WorkQueueLeasesPriorityAndExpiry", func(t *testing.T) { testWorkQueue(t, factory) })
	t.Run("SessionTxAtomicityAndRollback", func(t *testing.T) { testSessionTx(t, factory) })
	t.Run("EffectsAndProposalReceipts", func(t *testing.T) { testEffectsAndProposals(t, factory) })
	t.Run("DeletionTombstoneBlocksWrites", func(t *testing.T) { testDeletionTombstones(t, factory) })
	t.Run("OutboxWatermarkAndEpochRotation", func(t *testing.T) { testOutboxAndEpoch(t, factory) })
	t.Run("ShardSlotFencing", func(t *testing.T) { testShardSlotFencing(t, factory) })
	t.Run("A2AClaimStoreInvariants", func(t *testing.T) { testClaimStore(t, factory) })
	t.Run("SessionIndexAndRetention", func(t *testing.T) { testSessionIndex(t, factory) })
	t.Run("ArtifactMetaAndBlocking", func(t *testing.T) { testArtifactMeta(t, factory) })
	t.Run("SnapshotCacheMonotonicity", func(t *testing.T) { testSnapshotCache(t, factory) })
	t.Run("DeletionLifecycleAndEndUser", func(t *testing.T) { testDeletionLifecycle(t, factory) })
	t.Run("EffectLedgerBlobs", func(t *testing.T) { testEffectLedgerBlobs(t, factory) })
}

func (h Harness) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func (h Harness) sessionID(tag string) string {
	if h.NewSessionID != nil {
		return h.NewSessionID(tag)
	}
	return "ses_v1_000_000_" + tag
}

func (h Harness) childID(prefix, sessionID, tag string) string {
	if h.NewForSession != nil {
		return h.NewForSession(prefix, sessionID, tag)
	}
	return prefix + "_v1_000_" + tag
}

func outboxID(sessionID string, seq uint64, kind string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s:%d:%s", len(sessionID), sessionID, seq, kind)))
	return "out_" + hex.EncodeToString(sum[:])
}

func sessionCreatedEvent(bl, eu string) *v2.Event {
	return &v2.Event{
		Payload: &v2.Event_SessionCreated{
			SessionCreated: &v2.SessionCreated{BusinessLine: bl, EndUser: eu},
		},
	}
}

func outputEvent(effectID string) *v2.Event {
	return &v2.Event{
		Payload: &v2.Event_OutputDelivered{
			OutputDelivered: &v2.OutputDelivered{EffectId: effectID},
		},
	}
}

func openHarness(t *testing.T, factory Factory) (Harness, storage.CoreStores) {
	t.Helper()
	h := factory(t)
	if h.Backend == nil {
		t.Fatal("storagetest: factory returned nil Backend")
	}
	t.Cleanup(func() { _ = h.Backend.Close() })
	core := h.Backend.CoreStores()
	return h, core
}

func testEventLog(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ctx := t.Context()
	sid := h.sessionID("evlog")
	scope := storage.Scope{SessionID: sid, BusinessLine: "bl", EndUser: "u1"}

	if rows, err := core.Log.Read(ctx, sid, 0, 0); err != nil || len(rows) != 0 {
		t.Fatalf("empty Read = (%d, %v), want (0, nil)", len(rows), err)
	}

	head, err := core.Log.Append(ctx, scope, 0, nil, sessionCreatedEvent("bl", "u1"), outputEvent("eff1"))
	if err != nil || head != 2 {
		t.Fatalf("Append(0, 2 events) = (%d, %v), want (2, nil)", head, err)
	}

	// Optimistic concurrency: stale expectedSeq must return ErrConflict.
	if _, err := core.Log.Append(ctx, scope, 1, nil, outputEvent("stale")); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("stale Append err = %v, want ErrConflict", err)
	}

	// Verify monotonic seq and pagination.
	rows, err := core.Log.Read(ctx, sid, 0, 0)
	if err != nil || len(rows) != 2 {
		t.Fatalf("Read(0, 0) = (%d, %v), want (2, nil)", len(rows), err)
	}
	if rows[0].GetSeq() != 1 || rows[1].GetSeq() != 2 || rows[0].GetSessionId() != sid {
		t.Fatalf("unexpected seq/sid: %+v %+v", rows[0], rows[1])
	}
	page, err := core.Log.Read(ctx, sid, 1, 1)
	if err != nil || len(page) != 1 || page[0].GetSeq() != 2 {
		t.Fatalf("Read(1, 1) = (%d, %v), want seq=2", len(page), err)
	}

	// Wait wakes when a concurrent Append advances head.
	waitDone := make(chan uint64, 1)
	waitErr := make(chan error, 1)
	go func() {
		wCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		got, err := core.Log.Wait(wCtx, sid, 2)
		if err != nil {
			waitErr <- err
			return
		}
		waitDone <- got
	}()
	time.Sleep(15 * time.Millisecond)
	if head, err := core.Log.Append(ctx, scope, 2, nil, outputEvent("eff3")); err != nil || head != 3 {
		t.Fatalf("Append(2) = (%d, %v), want (3, nil)", head, err)
	}
	select {
	case err := <-waitErr:
		t.Fatalf("Wait failed: %v", err)
	case got := <-waitDone:
		if got < 3 {
			t.Fatalf("Wait returned %d, want >= 3", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Wait timed out after append")
	}
}

func testWakingLog(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ctx := t.Context()
	sid1 := h.sessionID("wake1")
	sid2 := h.sessionID("wake2")
	scope1 := storage.Scope{SessionID: sid1, BusinessLine: "bl", EndUser: "u1"}
	scope2 := storage.Scope{SessionID: sid2, BusinessLine: "bl", EndUser: "u2"}
	wake := storage.Wake{
		Class: storage.WorkClass{BusinessLine: "bl", Priority: storage.PriorityInteractive},
		Admission: storage.Admission{
			MaxReady: 1,
		},
	}

	// Stale expectedSeq must fail with ErrConflict and leave queue empty.
	if _, err := core.Waking.AppendAndEnqueue(ctx, scope1, 5, wake, nil, sessionCreatedEvent("bl", "u1")); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("stale AppendAndEnqueue err = %v, want ErrConflict", err)
	}
	if _, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{}); !errors.Is(err, storage.ErrEmpty) {
		t.Fatalf("queue should remain empty after failed AppendAndEnqueue, got err=%v", err)
	}

	// Atomic append + enqueue succeeds for sid1.
	head, err := core.Waking.AppendAndEnqueue(ctx, scope1, 0, wake, nil, sessionCreatedEvent("bl", "u1"))
	if err != nil || head != 1 {
		t.Fatalf("AppendAndEnqueue(sid1) = (%d, %v), want (1, nil)", head, err)
	}

	// Admission MaxReady=1 must reject sid2 atomically without writing events.
	if _, err := core.Waking.AppendAndEnqueue(ctx, scope2, 0, wake, nil, sessionCreatedEvent("bl", "u2")); !errors.Is(err, storage.ErrFull) {
		t.Fatalf("over-capacity AppendAndEnqueue err = %v, want ErrFull", err)
	}
	if rows, err := core.Log.Read(ctx, sid2, 0, 0); err != nil || len(rows) != 0 {
		t.Fatalf("rejected AppendAndEnqueue leaked %d event(s), err=%v", len(rows), err)
	}

	// sid1 is claimable in WorkQueue.
	lease, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{BusinessLines: []string{"bl"}})
	if err != nil || lease.SessionID != sid1 {
		t.Fatalf("Claim = (%+v, %v), want %s", lease, err, sid1)
	}
}

func testWorkQueue(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ctx := t.Context()
	bg := h.sessionID("wq_bg")
	res := h.sessionID("wq_res")
	inter := h.sessionID("wq_int")

	if err := core.Queue.Enqueue(ctx, bg, storage.WorkClass{BusinessLine: "bl", Priority: storage.PriorityBackground}); err != nil {
		t.Fatalf("Enqueue bg: %v", err)
	}
	if err := core.Queue.Enqueue(ctx, res, storage.WorkClass{BusinessLine: "bl", Priority: storage.PriorityResumed}); err != nil {
		t.Fatalf("Enqueue res: %v", err)
	}
	if err := core.Queue.Enqueue(ctx, inter, storage.WorkClass{BusinessLine: "bl", Priority: storage.PriorityInteractive}); err != nil {
		t.Fatalf("Enqueue inter: %v", err)
	}

	// Priority ordering: Interactive > Resumed > Background.
	l1, err := core.Queue.Claim(ctx, "w1", 10*time.Second, storage.WorkPool{})
	if err != nil || l1.SessionID != inter {
		t.Fatalf("1st claim = (%+v, %v), want %s", l1, err, inter)
	}
	l2, err := core.Queue.Claim(ctx, "w1", 10*time.Second, storage.WorkPool{})
	if err != nil || l2.SessionID != res {
		t.Fatalf("2nd claim = (%+v, %v), want %s", l2, err, res)
	}
	l3, err := core.Queue.Claim(ctx, "w1", 10*time.Second, storage.WorkPool{})
	if err != nil || l3.SessionID != bg {
		t.Fatalf("3rd claim = (%+v, %v), want %s", l3, err, bg)
	}
	if _, err := core.Queue.Claim(ctx, "w2", 10*time.Second, storage.WorkPool{}); !errors.Is(err, storage.ErrEmpty) {
		t.Fatalf("4th claim = %v, want ErrEmpty", err)
	}

	// Renew succeeds with valid lease, fails with forged token.
	if err := core.Queue.Renew(ctx, l1, 20*time.Second); err != nil {
		t.Fatalf("Renew valid lease: %v", err)
	}
	stale := *l1
	stale.Token++
	if err := core.Queue.Renew(ctx, &stale, 20*time.Second); !errors.Is(err, storage.ErrLeaseLost) {
		t.Fatalf("Renew stale lease = %v, want ErrLeaseLost", err)
	}

	// Release(done=true) removes l1; Release(done=false) re-exposes l2 immediately.
	if err := core.Queue.Release(ctx, l1, true); err != nil {
		t.Fatalf("Release done=true: %v", err)
	}
	if err := core.Queue.Release(ctx, l2, false); err != nil {
		t.Fatalf("Release done=false: %v", err)
	}
	l2Again, err := core.Queue.Claim(ctx, "w2", 10*time.Second, storage.WorkPool{})
	if err != nil || l2Again.SessionID != res {
		t.Fatalf("re-claim after Release(done=false) = (%+v, %v), want %s", l2Again, err, res)
	}
	// Park hides item until wake or expiry.
	if err := core.Queue.Park(ctx, l2Again, h.now().Add(time.Hour)); err != nil {
		t.Fatalf("Park: %v", err)
	}
	if _, err := core.Queue.Claim(ctx, "w2", 10*time.Second, storage.WorkPool{}); !errors.Is(err, storage.ErrEmpty) {
		t.Fatalf("parked item claimed prematurely: %v", err)
	}
	// Enqueue wakes parked item immediately.
	if err := core.Queue.Enqueue(ctx, res, storage.WorkClass{BusinessLine: "bl", Priority: storage.PriorityResumed}); err != nil {
		t.Fatalf("wake parked item: %v", err)
	}
	woken, err := core.Queue.Claim(ctx, "w2", 10*time.Second, storage.WorkPool{})
	if err != nil || woken.SessionID != res {
		t.Fatalf("claim woken item = (%+v, %v), want %s", woken, err, res)
	}
	if err := core.Queue.Remove(ctx, res); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if err := core.Queue.Renew(ctx, woken, 10*time.Second); !errors.Is(err, storage.ErrLeaseLost) {
		t.Fatalf("Renew after Remove = %v, want ErrLeaseLost", err)
	}

	// Lease expiry takeover using controllable clock.
	if h.Advance != nil {
		h.Advance(15 * time.Second)
		takeover, err := core.Queue.Claim(ctx, "w3", 10*time.Second, storage.WorkPool{})
		if err != nil || takeover.SessionID != bg || takeover.Holder != "w3" {
			t.Fatalf("expired takeover = (%+v, %v), want %s by w3", takeover, err, bg)
		}
	}
}

func testSessionTx(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ctx := t.Context()
	sid := h.sessionID("tx")
	effID := h.childID("eff", sid, "tx1")
	scope := storage.Scope{SessionID: sid, BusinessLine: "bl", EndUser: "u1"}

	if _, err := core.Log.Append(ctx, scope, 0, nil, sessionCreatedEvent("bl", "u1")); err != nil {
		t.Fatalf("seed session: %v", err)
	}
	if err := core.Effects.CreateEffect(ctx, storage.EffectRecord{
		SessionID:         sid,
		EffectID:          effID,
		ExecID:            "exec_1",
		AdapterID:         "output",
		CapabilityID:      "output",
		CapabilityVersion: "1",
		Recipient:         "u1",
		Resource:          "reply",
		DispatchStage:     "ready",
		ParamsSHA256:      strings.Repeat("a", 64),
		ProjectionSHA256:  strings.Repeat("b", 64),
		ReconcileUntil:    h.now().Add(time.Hour),
		PayloadJSON:       "{}",
	}); err != nil {
		t.Fatalf("CreateEffect: %v", err)
	}

	// 1. Atomic rollback: update effect then fail append with stale seq=0.
	err := core.SessionTx.RunSessionTx(ctx, scope, func(txCtx context.Context, tx storage.TxStores) error {
		if err := tx.Effects.UpdateEffectStage(txCtx, sid, effID, "dispatch_started"); err != nil {
			return err
		}
		_, err := tx.Log.Append(txCtx, scope, 0, nil, outputEvent(effID))
		return err
	})
	if !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("stale tx err = %v, want ErrConflict", err)
	}
	afterRollback, err := core.Effects.GetEffect(ctx, sid, effID)
	if err != nil {
		t.Fatalf("GetEffect after rollback: %v", err)
	}
	if afterRollback.DispatchStage != "ready" {
		t.Fatalf("rollback leaked effect mutation: stage=%q, want ready", afterRollback.DispatchStage)
	}

	// 2. Atomic commit succeeds on matching seq=1.
	err = core.SessionTx.RunSessionTx(ctx, scope, func(txCtx context.Context, tx storage.TxStores) error {
		if err := tx.Effects.UpdateEffectStage(txCtx, sid, effID, "dispatch_started"); err != nil {
			return err
		}
		_, err := tx.Log.Append(txCtx, scope, 1, nil, outputEvent(effID))
		return err
	})
	if err != nil {
		t.Fatalf("valid tx commit: %v", err)
	}
	events, err := core.Log.Read(ctx, sid, 1, 0)
	if err != nil || len(events) != 1 || events[0].GetOutputDelivered().GetEffectId() != effID {
		t.Fatalf("post-commit events = (%d, %v)", len(events), err)
	}

	// 3. Per-session mutual exclusion: concurrent RunSessionTx must not overlap.
	var active, maxActive atomic.Int32
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			_ = core.SessionTx.RunSessionTx(ctx, scope, func(txCtx context.Context, _ storage.TxStores) error {
				cur := active.Add(1)
				for old := maxActive.Load(); cur > old && !maxActive.CompareAndSwap(old, cur); old = maxActive.Load() {
				}
				time.Sleep(5 * time.Millisecond)
				active.Add(-1)
				return nil
			})
		})
	}
	wg.Wait()
	if maxActive.Load() > 1 {
		t.Fatalf("concurrent RunSessionTx overlapped on same session: maxActive=%d", maxActive.Load())
	}
}

func testEffectsAndProposals(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ctx := t.Context()
	sid := h.sessionID("eff")
	effID := h.childID("eff", sid, "e1")
	propID := h.childID("prp", sid, "p1")

	if err := core.Effects.CreateEffect(ctx, storage.EffectRecord{
		SessionID:         sid,
		EffectID:          effID,
		ExecID:            "exec_1",
		AdapterID:         "capability",
		CapabilityID:      "cap.send",
		CapabilityVersion: "1",
		Recipient:         "rcpt",
		Resource:          "res",
		DispatchStage:     "ready",
		ParamsSHA256:      strings.Repeat("a", 64),
		ProjectionSHA256:  strings.Repeat("b", 64),
		ReconcileUntil:    h.now().Add(time.Hour),
		PayloadJSON:       `{"k":"v"}`,
	}); err != nil {
		t.Fatalf("CreateEffect: %v", err)
	}
	got, err := core.Effects.GetEffect(ctx, sid, effID)
	if err != nil || got.EffectID != effID || got.DispatchStage != "ready" {
		t.Fatalf("GetEffect = (%+v, %v)", got, err)
	}
	if err := core.Effects.RecordProposal(ctx, storage.ProposalRecord{
		SessionID:      sid,
		ProposalID:     propID,
		ProposalDigest: strings.Repeat("d", 64),
		AcceptedSeq:    2,
		ResultJSON:     []byte(`{"ok":true}`),
	}); err != nil {
		t.Fatalf("RecordProposal: %v", err)
	}
	prop, err := core.Effects.GetProposal(ctx, sid, propID)
	if err != nil || prop.ProposalID != propID || prop.AcceptedSeq != 2 {
		t.Fatalf("GetProposal = (%+v, %v)", prop, err)
	}
	if err := core.Effects.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if _, err := core.Effects.GetEffect(ctx, sid, effID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("GetEffect after DeleteSession = %v, want ErrNotFound", err)
	}
}

func testDeletionTombstones(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ctx := t.Context()
	sid := h.sessionID("del")
	scope := storage.Scope{SessionID: sid, BusinessLine: "bl", EndUser: "u_del"}

	if _, err := core.Log.Append(ctx, scope, 0, nil, sessionCreatedEvent("bl", "u_del")); err != nil {
		t.Fatalf("initial append: %v", err)
	}
	if gone, err := core.Deletions.Deleted(ctx, sid); err != nil || gone {
		t.Fatalf("Deleted before mark = (%v, %v), want (false, nil)", gone, err)
	}
	if err := core.Deletions.MarkDeleted(ctx, sid, "bl", "user_request", "req-1"); err != nil {
		t.Fatalf("MarkDeleted: %v", err)
	}
	if gone, err := core.Deletions.Deleted(ctx, sid); err != nil || !gone {
		t.Fatalf("Deleted after mark = (%v, %v), want (true, nil)", gone, err)
	}

	// EventLogTombstone invariant: tombstoned session must reject all writes with ErrGone.
	if _, err := core.Log.Append(ctx, scope, 1, nil, outputEvent("dirty")); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("Append after tombstone = %v, want ErrGone", err)
	}
	if _, err := core.Waking.AppendAndEnqueue(ctx, scope, 1, storage.Wake{
		Class: storage.WorkClass{BusinessLine: "bl", Priority: storage.PriorityInteractive},
	}, nil, outputEvent("dirty")); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("AppendAndEnqueue after tombstone = %v, want ErrGone", err)
	}
	if err := core.SessionTx.RunSessionTx(ctx, scope, func(txCtx context.Context, _ storage.TxStores) error {
		return nil
	}); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("RunSessionTx after tombstone = %v, want ErrGone", err)
	}

	// Physical Delete after tombstone clears log.
	if err := core.Log.Delete(ctx, sid); err != nil {
		t.Fatalf("Log.Delete: %v", err)
	}
	if rows, err := core.Log.Read(ctx, sid, 0, 0); err != nil || len(rows) != 0 {
		t.Fatalf("Read after Delete = (%d, %v), want (0, nil)", len(rows), err)
	}

	// EndUser tombstone barrier blocks new sessions for that user.
	if err := core.Deletions.MarkEndUserDeleted(ctx, "bl", "u_gone", "erasure", "req-eu"); err != nil {
		t.Fatalf("MarkEndUserDeleted: %v", err)
	}
	if gone, err := core.Deletions.EndUserDeleted(ctx, "bl", "u_gone"); err != nil || !gone {
		t.Fatalf("EndUserDeleted = (%v, %v), want (true, nil)", gone, err)
	}
	sid2 := h.sessionID("del_eu")
	if _, err := core.Log.Append(ctx, storage.Scope{SessionID: sid2, BusinessLine: "bl", EndUser: "u_gone"}, 0, nil, sessionCreatedEvent("bl", "u_gone")); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("Append for erased end user = %v, want ErrGone", err)
	}
}

func testOutboxAndEpoch(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ctx := t.Context()
	sid := h.sessionID("outbox")
	scope := storage.Scope{SessionID: sid, BusinessLine: "bl", EndUser: "u1"}

	env := storage.OutboxEnvelope{
		EnvelopeID:   outboxID(sid, 1, "execution_completed"),
		BusinessLine: "bl",
		EndUser:      "u1",
		SessionID:    sid,
		Seq:          1,
		Kind:         "execution_completed",
	}
	if _, err := core.Log.Append(ctx, scope, 0, []storage.OutboxEnvelope{env}, sessionCreatedEvent("bl", "u1")); err != nil {
		t.Fatalf("Append with envelope: %v", err)
	}
	listed, err := core.Outbox.List(ctx, "bl")
	if err != nil || len(listed) != 1 || listed[0].EnvelopeID != env.EnvelopeID {
		t.Fatalf("Outbox.List = (%+v, %v)", listed, err)
	}
	page, err := core.Outbox.Read(ctx, "bl", "", []string{"execution_completed"}, 10)
	if err != nil || len(page.Events) != 1 || page.NextCursor == "" {
		t.Fatalf("Outbox.Read = (%+v, %v)", page, err)
	}

	// OutboxWatermark invariant: RotateEpoch must invalidate prior cursors with ErrEpoch.
	if err := core.Outbox.RotateEpoch(ctx); err != nil {
		if errors.Is(err, storage.ErrUnsupported) {
			t.Skip("backend does not support outbox epoch rotation")
		}
		t.Fatalf("RotateEpoch: %v", err)
	}
	if _, err := core.Outbox.Read(ctx, "bl", page.NextCursor, []string{"execution_completed"}, 10); !errors.Is(err, storage.ErrEpoch) {
		t.Fatalf("Read with pre-rotation cursor = %v, want ErrEpoch", err)
	}

	// DeleteSession clears ordinary envelopes while preserving session_deleted envelopes.
	if err := core.Deletions.MarkDeleted(ctx, sid, "bl", "cleanup", "req-del"); err != nil {
		t.Fatalf("MarkDeleted: %v", err)
	}
	if err := core.Outbox.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("Outbox.DeleteSession: %v", err)
	}
	remaining, err := core.Outbox.List(ctx, "bl")
	if err != nil {
		t.Fatalf("Outbox.List after DeleteSession: %v", err)
	}
	for _, e := range remaining {
		if e.Kind != "session_deleted" {
			t.Fatalf("ordinary envelope %q survived DeleteSession", e.Kind)
		}
	}
}

func testShardSlotFencing(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.ShardFence == nil {
		t.Skip("backend does not expose ShardFencer (unsharded)")
	}
	ctx := t.Context()
	sid := h.sessionID("fence")
	slot := core.ShardFence.SlotForSession(sid)
	scope := storage.Scope{SessionID: sid, BusinessLine: "bl", EndUser: "u1"}

	if err := core.ShardFence.FenceSlot(ctx, slot); err != nil {
		t.Fatalf("FenceSlot(%d): %v", slot, err)
	}
	if _, err := core.Log.Append(ctx, scope, 0, nil, sessionCreatedEvent("bl", "u1")); !errors.Is(err, storage.ErrSlotFenced) {
		t.Fatalf("Append on fenced slot = %v, want ErrSlotFenced", err)
	}
	if err := core.ShardFence.UnfenceSlot(ctx, slot); err != nil {
		t.Fatalf("UnfenceSlot(%d): %v", slot, err)
	}
	if head, err := core.Log.Append(ctx, scope, 0, nil, sessionCreatedEvent("bl", "u1")); err != nil || head != 1 {
		t.Fatalf("Append after UnfenceSlot = (%d, %v), want (1, nil)", head, err)
	}
}

func testClaimStore(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	if core.Claims == nil {
		t.Skip("backend does not expose A2A ClaimStore")
	}
	ctx := t.Context()
	now := h.now()
	exp := now.Add(time.Hour)
	c := storage.Claim{JTI: "jti-1", EffectID: "eff-1", ExpiresAt: exp}

	got, dup, err := core.Claims.Claim(ctx, c)
	if err != nil || dup || got.JTI != "jti-1" {
		t.Fatalf("1st Claim = (%+v, %v, %v)", got, dup, err)
	}
	// Idempotent duplicate claim.
	got, dup, err = core.Claims.Claim(ctx, c)
	if err != nil || !dup || got.JTI != "jti-1" {
		t.Fatalf("duplicate Claim = (%+v, %v, %v)", got, dup, err)
	}
	// Replay conflicts: same JTI different effect, or same effect different JTI.
	if _, _, err := core.Claims.Claim(ctx, storage.Claim{JTI: "jti-1", EffectID: "eff-2", ExpiresAt: exp}); !errors.Is(err, storage.ErrReplayConflict) {
		t.Fatalf("conflicting effect Claim = %v, want ErrReplayConflict", err)
	}
	if _, _, err := core.Claims.Claim(ctx, storage.Claim{JTI: "jti-2", EffectID: "eff-1", ExpiresAt: exp}); !errors.Is(err, storage.ErrReplayConflict) {
		t.Fatalf("conflicting JTI Claim = %v, want ErrReplayConflict", err)
	}
	// BindTask single-bind invariant.
	if err := core.Claims.BindTask(ctx, "eff-1", "task-A", now); err != nil {
		t.Fatalf("BindTask: %v", err)
	}
	if err := core.Claims.BindTask(ctx, "eff-1", "task-A", now); err != nil {
		t.Fatalf("idempotent BindTask: %v", err)
	}
	if err := core.Claims.BindTask(ctx, "eff-1", "task-B", now); !errors.Is(err, storage.ErrReplayConflict) {
		t.Fatalf("conflicting BindTask = %v, want ErrReplayConflict", err)
	}
	loaded, err := core.Claims.Get(ctx, "eff-1", now)
	if err != nil || loaded.RemoteTaskID != "task-A" {
		t.Fatalf("Get = (%+v, %v)", loaded, err)
	}
	// Expiry and pruning.
	afterExp := exp.Add(time.Second)
	if _, err := core.Claims.Get(ctx, "eff-1", afterExp); !errors.Is(err, storage.ErrClaimMissing) {
		t.Fatalf("Get expired = %v, want ErrClaimMissing", err)
	}
	if err := core.Claims.Prune(ctx, afterExp); err != nil {
		t.Fatalf("Prune: %v", err)
	}
}
