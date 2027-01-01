// Package storagetest exports the official Yanshi StorageProvider conformance
// test suite. Any third-party or company-cloud database driver (MySQL, TiDB,
// OceanBase, distributed KV, etc.) can exercise storage consistency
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
//   - RunSessionTx serialization and rollback of effects, log, outbox and wakeups
//   - Effects & ProposalReceipts persistence and cleanup
//   - Deletion tombstones blocking dirty writes (EventLogTombstone.tla)
//   - Outbox visibility, watermark cursor pagination, and epoch rotation (OutboxWatermark.tla)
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

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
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
	t.Run("SessionTxWakeRollback", func(t *testing.T) { testSessionTxWakeRollback(t, factory) })
	t.Run("WorkQueueLeasesPriorityAndExpiry", func(t *testing.T) { testWorkQueue(t, factory) })
	t.Run("SessionTxAtomicityAndRollback", func(t *testing.T) { testSessionTx(t, factory) })
	t.Run("EffectsAndProposalReceipts", func(t *testing.T) { testEffectsAndProposals(t, factory) })
	t.Run("DeletionTombstoneBlocksWrites", func(t *testing.T) { testDeletionTombstones(t, factory) })
	t.Run("OutboxWatermarkAndEpochRotation", func(t *testing.T) { testOutboxAndEpoch(t, factory) })
	t.Run("SessionIndexAndRetention", func(t *testing.T) { testSessionIndex(t, factory) })
	t.Run("ArtifactMetaAndBlocking", func(t *testing.T) { testArtifactMeta(t, factory) })
	t.Run("SnapshotCacheMonotonicity", func(t *testing.T) { testSnapshotCache(t, factory) })
	t.Run("DeletionLifecycleAndEndUser", func(t *testing.T) { testDeletionLifecycle(t, factory) })
	t.Run("NodeDirectoryAndInbox", func(t *testing.T) { testNodeDirectoryAndInbox(t, factory) })
	t.Run("InputIndexAppendLookupAndBackfill", func(t *testing.T) { testInputIndex(t, factory) })
	t.Run("InteractionIndexLifecycleAndWatermark", func(t *testing.T) { testInteractionIndex(t, factory) })
	t.Run("JanitorQueueLeases", func(t *testing.T) { testJanitorQueue(t, factory) })
	t.Run("ArchiveStoreManifestAndPrune", func(t *testing.T) { testArchiveStore(t, factory) })
	t.Run("OptionalFastPathEquivalence", func(t *testing.T) { testOptionalFastPaths(t, factory) })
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

func sessionCreatedEvent(bl, eu string) *v1.Event {
	return &v1.Event{
		Payload: &v1.Event_SessionCreated{
			SessionCreated: &v1.SessionCreated{BusinessLine: bl, EndUser: eu},
		},
	}
}

func outputEvent(effectID string) *v1.Event {
	return &v1.Event{
		Payload: &v1.Event_OutputDelivered{
			OutputDelivered: &v1.OutputDelivered{EffectId: effectID},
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
	if err := core.ValidateForRoles(false, nil); err != nil {
		t.Fatalf("storagetest: %v", err)
	}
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

func testSessionTxWakeRollback(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ctx := t.Context()
	ledger, coord, delivery := core.Ledger(), core.Coordination(), core.Delivery()
	sid := h.sessionID("wake_rollback")
	scope := storage.Scope{SessionID: sid, BusinessLine: "bl", EndUser: "u"}
	wake := storage.Wake{Class: storage.WorkClass{BusinessLine: "bl", Priority: storage.PriorityInteractive}}
	env := storage.OutboxEnvelope{EnvelopeID: outboxID(sid, 1, "execution_completed"), SessionID: sid, Seq: 1, Kind: "execution_completed", BusinessLine: "bl", EndUser: "u"}
	abort := errors.New("abort session transaction")
	run := func(result error) error {
		return ledger.SessionTx.RunSessionTx(ctx, scope, func(txCtx context.Context, tx storage.TxStores) error {
			if err := tx.Validate(core.Interactions != nil); err != nil {
				return err
			}
			if _, err := tx.Waking.AppendAndEnqueue(txCtx, scope, 0, wake, []storage.OutboxEnvelope{env}, sessionCreatedEvent("bl", "u")); err != nil {
				return err
			}
			return result
		})
	}
	if err := run(abort); !errors.Is(err, abort) {
		t.Fatalf("abort = %v", err)
	}
	check := func(want int) {
		t.Helper()
		events, err := ledger.Log.Read(ctx, sid, 0, 0)
		if err != nil || len(events) != want {
			t.Fatalf("log count = %d, want %d, err = %v", len(events), want, err)
		}
		rows, err := delivery.Outbox.List(ctx, "bl")
		if err != nil || len(rows) != want {
			t.Fatalf("outbox count = %d, want %d, err = %v", len(rows), want, err)
		}
	}
	check(0)
	if _, err := coord.Queue.Claim(ctx, "worker", time.Minute, storage.WorkPool{}); !errors.Is(err, storage.ErrEmpty) {
		t.Fatalf("wake survived rollback: %v", err)
	}
	if err := run(nil); err != nil {
		t.Fatalf("retry = %v", err)
	}
	check(1)
	if lease, err := coord.Queue.Claim(ctx, "worker", time.Minute, storage.WorkPool{}); err != nil || lease == nil || lease.SessionID != sid {
		t.Fatalf("missing committed wake: %v", err)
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
	key := storage.Key{SessionID: sid, EffectID: effID}
	now := h.now().UTC().Truncate(time.Microsecond)
	baseEffect := storage.Effect{
		Key:                   key,
		ExecID:                "exec_1",
		AdapterID:             "output",
		CapabilityID:          "output",
		CapabilityVersion:     "1",
		Recipient:             "u1",
		Resource:              "reply",
		DispatchStage:         storage.EffectReady,
		OutcomeKnowledge:      storage.EffectPending,
		CancelDisposition:     storage.EffectCancelNone,
		ParamsSHA256:          strings.Repeat("a", 64),
		ProjectionSHA256:      strings.Repeat("b", 64),
		AuthorizationEpoch:    1,
		ReconcileUntil:        now.Add(time.Hour),
		CreatedAt:             now,
		UpdatedAt:             now,
		ParamsJSON:            "{}",
		SafetyProjectionProto: "projection",
	}
	if err := core.Effects.Insert(ctx, baseEffect); err != nil {
		t.Fatalf("Effects.Insert: %v", err)
	}

	// 1. Atomic rollback: update effect then fail append with stale seq=0.
	err := core.SessionTx.RunSessionTx(ctx, scope, func(txCtx context.Context, tx storage.TxStores) error {
		if err := tx.Validate(core.Interactions != nil); err != nil {
			return err
		}
		if _, err := tx.Effects.Update(txCtx, key, func(e *storage.Effect, _ storage.PutEffectReceipt) error {
			e.DispatchStage = storage.EffectDispatchStarted
			e.DeliveryNo = 1
			e.DispatchEpoch = 1
			e.DispatchedAt = now
			return nil
		}); err != nil {
			return err
		}
		_, err := tx.Log.Append(txCtx, scope, 0, nil, outputEvent(effID))
		return err
	})
	if !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("stale tx err = %v, want ErrConflict", err)
	}
	afterRollback, err := core.Effects.Get(ctx, key)
	if err != nil {
		t.Fatalf("Effects.Get after rollback: %v", err)
	}
	if afterRollback.DispatchStage != storage.EffectReady {
		t.Fatalf("rollback leaked effect mutation: stage=%q, want ready", afterRollback.DispatchStage)
	}

	// 2. Atomic commit succeeds on matching seq=1.
	err = core.SessionTx.RunSessionTx(ctx, scope, func(txCtx context.Context, tx storage.TxStores) error {
		if err := tx.Validate(core.Interactions != nil); err != nil {
			return err
		}
		if _, err := tx.Effects.Update(txCtx, key, func(e *storage.Effect, _ storage.PutEffectReceipt) error {
			e.DispatchStage = storage.EffectDispatchStarted
			e.DeliveryNo = 1
			e.DispatchEpoch = 1
			e.DispatchedAt = now
			return nil
		}); err != nil {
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

	// 4. Interaction index rollback on explicit error, log conflict, and panic (Repro C).
	if core.Interactions != nil {
		sidInter := h.sessionID("tx-inter")
		scopeInter := storage.Scope{SessionID: sidInter, BusinessLine: "bl", EndUser: "u1"}
		evCreated := sessionCreatedEvent("bl", "u1")

		// 4a. Explicit error rollback leaves interaction watermark at 0 and log empty.
		wantErr := errors.New("explicit rollback")
		err = core.SessionTx.RunSessionTx(ctx, scopeInter, func(txCtx context.Context, tx storage.TxStores) error {
			if err := tx.Interactions.IndexAppend(txCtx, sidInter, 0, []*v1.Event{evCreated}); err != nil {
				return err
			}
			if _, err := tx.Log.Append(txCtx, scopeInter, 0, nil, evCreated); err != nil {
				return err
			}
			return wantErr
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("explicit rollback err = %v, want %v", err, wantErr)
		}
		wm, err := core.Interactions.Watermark(ctx, sidInter)
		if err != nil || wm != 0 {
			t.Fatalf("interaction watermark after error rollback = (%d, %v), want (0, nil)", wm, err)
		}
		evts, err := core.Log.Read(ctx, sidInter, 0, 0)
		if err != nil || len(evts) != 0 {
			t.Fatalf("events after error rollback = (%d, %v), want (0, nil)", len(evts), err)
		}

		// 4b. Panic inside callback rolls back effects, proposals, interactions, and staged log.
		keyPanic := storage.Key{SessionID: sidInter, EffectID: h.childID("eff", sidInter, "p1")}
		panicEffect := baseEffect
		panicEffect.Key = keyPanic
		func() {
			defer func() { _ = recover() }()
			_ = core.SessionTx.RunSessionTx(ctx, scopeInter, func(txCtx context.Context, tx storage.TxStores) error {
				if err := tx.Effects.Insert(txCtx, panicEffect); err != nil {
					return err
				}
				if err := tx.Interactions.IndexAppend(txCtx, sidInter, 0, []*v1.Event{evCreated}); err != nil {
					return err
				}
				if _, err := tx.Log.Append(txCtx, scopeInter, 0, nil, evCreated); err != nil {
					return err
				}
				panic("simulated callback panic")
			})
		}()
		if wm, err := core.Interactions.Watermark(ctx, sidInter); err != nil || wm != 0 {
			t.Fatalf("interaction watermark after panic = (%d, %v), want (0, nil)", wm, err)
		}
		if _, err := core.Effects.Get(ctx, keyPanic); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("effect after panic err = %v, want ErrNotFound", err)
		}
		if evts, err := core.Log.Read(ctx, sidInter, 0, 0); err != nil || len(evts) != 0 {
			t.Fatalf("events after panic = (%d, %v), want (0, nil)", len(evts), err)
		}
	}

	// 5. Cross-session confinement, read-only deletions, nested tx, and expired-handle rejection.
	otherSid := h.sessionID("tx-other")
	var leakedTx storage.TxStores
	var leakedCtx context.Context
	err = core.SessionTx.RunSessionTx(ctx, scope, func(txCtx context.Context, tx storage.TxStores) error {
		leakedTx = tx
		leakedCtx = txCtx
		if _, err := tx.Log.Read(txCtx, otherSid, 0, 0); err == nil {
			t.Fatal("cross-session tx.Log.Read must fail")
		}
		if err := tx.Log.Delete(txCtx, sid); err == nil {
			t.Fatal("tx.Log.Delete inside transaction must fail")
		}
		if _, err := tx.Effects.Get(txCtx, storage.Key{SessionID: otherSid, EffectID: "e1"}); err == nil {
			t.Fatal("cross-session tx.Effects.Get must fail")
		}
		if _, err := tx.Proposals.GetProposalReceipt(txCtx, otherSid, "p1"); err == nil {
			t.Fatal("cross-session tx.Proposals.GetProposalReceipt must fail")
		}
		if _, writable := any(tx.Deletions).(storage.DeletionStore); writable {
			t.Fatal("tx.Deletions inside transaction must not expose writable DeletionStore")
		}
		if _, err := tx.Deletions.Get(txCtx, otherSid); err == nil {
			t.Fatal("cross-session tx.Deletions.Get must fail")
		}
		if core.Interactions != nil {
			if _, err := tx.Interactions.Watermark(txCtx, otherSid); err == nil {
				t.Fatal("cross-session tx.Interactions.Watermark must fail")
			}
		}
		if err := core.SessionTx.RunSessionTx(txCtx, scope, func(context.Context, storage.TxStores) error { return nil }); err == nil {
			t.Fatal("nested RunSessionTx must fail")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("confinement tx err = %v", err)
	}
	// Expired handles/context after RunSessionTx returns must fail closed.
	if _, err := leakedTx.Log.Read(leakedCtx, sid, 0, 0); err == nil {
		t.Fatal("expired tx.Log.Read must fail")
	}
	if _, err := leakedTx.Effects.Get(leakedCtx, key); err == nil {
		t.Fatal("expired tx.Effects.Get must fail")
	}
	if _, err := leakedTx.Deletions.Get(leakedCtx, sid); err == nil {
		t.Fatal("expired tx.Deletions.Get must fail")
	}
	if core.Interactions != nil {
		if _, err := leakedTx.Interactions.Watermark(leakedCtx, sid); err == nil {
			t.Fatal("expired tx.Interactions.Watermark must fail")
		}
	}

	// 6. Concurrent rollback on sidA must not disturb committed mutations on sidB.
	// Uses concurrent goroutines without a blocking handshake inside tx so global-lock
	// memory implementations do not deadlock while per-session backends exercise true overlap.
	sidA := h.sessionID("tx-iso-a")
	sidB := h.sessionID("tx-iso-b")
	scopeA := storage.Scope{SessionID: sidA, BusinessLine: "bl", EndUser: "u1"}
	scopeB := storage.Scope{SessionID: sidB, BusinessLine: "bl", EndUser: "u2"}
	keyB := storage.Key{SessionID: sidB, EffectID: h.childID("eff", sidB, "b1")}
	effB := baseEffect
	effB.Key = keyB
	var errB error
	var wgIso sync.WaitGroup
	wgIso.Go(func() {
		_ = core.SessionTx.RunSessionTx(ctx, scopeA, func(txCtx context.Context, tx storage.TxStores) error {
			effA := baseEffect
			effA.Key = storage.Key{SessionID: sidA, EffectID: h.childID("eff", sidA, "a1")}
			_ = tx.Effects.Insert(txCtx, effA)
			time.Sleep(15 * time.Millisecond)
			return errors.New("abort sidA")
		})
	})
	wgIso.Go(func() {
		time.Sleep(5 * time.Millisecond)
		errB = core.SessionTx.RunSessionTx(ctx, scopeB, func(txCtx context.Context, tx storage.TxStores) error {
			return tx.Effects.Insert(txCtx, effB)
		})
	})
	wgIso.Wait()
	if errB != nil {
		t.Fatalf("sidB commit err = %v", errB)
	}
	if _, err := core.Effects.Get(ctx, keyB); err != nil {
		t.Fatalf("sidB committed effect lost after sidA rollback: %v", err)
	}
}

func testEffectsAndProposals(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ctx := t.Context()
	now := h.now().UTC().Truncate(time.Microsecond)
	sid := h.sessionID("eff")
	effID := h.childID("eff", sid, "e1")
	propID := h.childID("prp", sid, "p1")
	key := storage.Key{SessionID: sid, EffectID: effID}

	row := storage.Effect{
		Key:                   key,
		ExecID:                "exec_1",
		AdapterID:             "capability",
		CapabilityID:          "cap.send",
		CapabilityVersion:     "1",
		Recipient:             "rcpt",
		Resource:              "res",
		DispatchStage:         storage.EffectReady,
		OutcomeKnowledge:      storage.EffectPending,
		CancelDisposition:     storage.EffectCancelNone,
		ParamsSHA256:          strings.Repeat("a", 64),
		ProjectionSHA256:      strings.Repeat("b", 64),
		AuthorizationEpoch:    1,
		ReconcileUntil:        now.Add(time.Hour),
		CreatedAt:             now,
		UpdatedAt:             now,
		ParamsJSON:            `{"k":"v"}`,
		SafetyProjectionProto: "projection",
	}
	if err := core.Effects.Insert(ctx, row); err != nil {
		t.Fatalf("Effects.Insert: %v", err)
	}
	if err := core.Effects.Insert(ctx, row); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("duplicate Effects.Insert = %v, want ErrConflict", err)
	}
	got, err := core.Effects.Get(ctx, key)
	if err != nil || got.EffectID != effID || got.DispatchStage != storage.EffectReady {
		t.Fatalf("Effects.Get = (%+v, %v)", got, err)
	}

	// Update to dispatch_started with due reconcile and deduplicated receipt insertion.
	rcpt := storage.EffectReceipt{
		DispatchEpoch: 1,
		Outcome:       storage.EffectPending,
		Cancel:        storage.EffectCancelNone,
		EvidenceRef:   "ev://1",
	}
	updated, err := core.Effects.Update(ctx, key, func(e *storage.Effect, put storage.PutEffectReceipt) error {
		e.DispatchStage = storage.EffectDispatchStarted
		e.DispatchEpoch = 1
		e.DeliveryNo = 1
		e.DispatchedAt = now
		e.NextReconcileAt = now.Add(-time.Second)
		ins, perr := put("rcpt-1", rcpt, now)
		if perr != nil || !ins {
			return fmt.Errorf("first put receipt: ins=%v err=%w", ins, perr)
		}
		return nil
	})
	if err != nil || updated.DispatchStage != storage.EffectDispatchStarted {
		t.Fatalf("Effects.Update = (%+v, %v)", updated, err)
	}
	if _, err := core.Effects.Update(ctx, key, func(_ *storage.Effect, put storage.PutEffectReceipt) error {
		ins, perr := put("rcpt-1", rcpt, now)
		if perr != nil || ins {
			return fmt.Errorf("idempotent replay receipt: ins=%v err=%w", ins, perr)
		}
		return nil
	}); err != nil {
		t.Fatalf("idempotent receipt replay Update = %v", err)
	}
	if _, err := core.Effects.Update(ctx, key, func(_ *storage.Effect, put storage.PutEffectReceipt) error {
		conflicting := rcpt
		conflicting.Outcome = storage.EffectSucceeded
		_, err := put("rcpt-1", conflicting, now)
		return err
	}); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("conflicting receipt put = %v, want ErrConflict", err)
	}

	if dueKey, _, err := core.Effects.PeekDue(ctx, now); err != nil || dueKey != key {
		t.Fatalf("PeekDue = (%+v, %v), want %+v", dueKey, err, key)
	}
	claimed, err := core.Effects.Claim(ctx, now, now.Add(time.Minute), 10)
	if err != nil || len(claimed) != 1 || claimed[0].Key != key {
		t.Fatalf("Claim = (%+v, %v)", claimed, err)
	}
	claimed2, err := core.Effects.Claim(ctx, now, now.Add(time.Minute), 10)
	if err != nil || len(claimed2) != 0 {
		t.Fatalf("second Claim during lease = (%d, %v), want 0", len(claimed2), err)
	}
	if stats, err := core.Effects.ReconcileStats(ctx); err != nil || stats.Pending < 1 {
		t.Fatalf("ReconcileStats = (%+v, %v)", stats, err)
	}

	if _, err := core.Proposals.PutProposalReceipt(ctx, storage.ProposalReceipt{
		SessionID:      sid,
		ProposalID:     propID,
		ProposalDigest: strings.Repeat("d", 64),
		AcceptedSeq:    2,
		ResultJSON:     []byte(`{"ok":true}`),
		CreatedAt:      now,
	}); err != nil {
		t.Fatalf("PutProposalReceipt: %v", err)
	}
	prop, err := core.Proposals.GetProposalReceipt(ctx, sid, propID)
	if err != nil || prop.ProposalID != propID || prop.AcceptedSeq != 2 {
		t.Fatalf("GetProposalReceipt = (%+v, %v)", prop, err)
	}
	if has, err := core.Effects.HasSession(ctx, sid); err != nil || !has {
		t.Fatalf("Effects.HasSession = (%v, %v)", has, err)
	}
	if has, err := core.Proposals.HasSession(ctx, sid); err != nil || !has {
		t.Fatalf("Proposals.HasSession = (%v, %v)", has, err)
	}
	if err := core.Effects.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("Effects.DeleteSession: %v", err)
	}
	if err := core.Proposals.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("Proposals.DeleteSession: %v", err)
	}
	if _, err := core.Effects.Get(ctx, key); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("Effects.Get after DeleteSession = %v, want ErrNotFound", err)
	}
	if has, err := core.Effects.HasSession(ctx, sid); err != nil || has {
		t.Fatalf("Effects.HasSession after delete = (%v, %v)", has, err)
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
	if gone, err := storage.Deleted(ctx, core.Deletions, sid); err != nil || gone {
		t.Fatalf("Deleted before mark = (%v, %v), want (false, nil)", gone, err)
	}
	if _, err := core.Deletions.Mark(ctx, &storage.SessionTombstone{
		SessionID: sid, BusinessLine: "bl", Reason: "user_request", RequestID: "req-1", RequestedAt: h.now(),
	}); err != nil {
		t.Fatalf("Mark: %v", err)
	}
	if gone, err := storage.Deleted(ctx, core.Deletions, sid); err != nil || !gone {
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
	if _, err := core.Deletions.MarkEndUser(ctx, &storage.EndUserTombstone{
		BusinessLine: "bl", EndUser: "u_gone", RequestID: "req-eu", RequestedAt: h.now(),
	}); err != nil {
		t.Fatalf("MarkEndUser: %v", err)
	}
	if gone, err := storage.EndUserDeleted(ctx, core.Deletions, "bl", "u_gone"); err != nil || !gone {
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
	// Under shared PostgreSQL instances (e.g. parallel test packages), pg_snapshot_xmin
	// may briefly trail the just-committed xid8 until unrelated transactions finish.
	// Advance with Wait/cursor just like a real Outbox consumer until the envelope becomes visible.
	var page storage.OutboxPage
	var cursor string
	deadline := time.Now().Add(5 * time.Second)
	for {
		var err error
		page, err = core.Outbox.Read(ctx, storage.OutboxRequest{
			BusinessLine: "bl",
			After:        cursor,
			Kinds:        []storage.OutboxKind{storage.OutboxExecutionCompleted},
			Limit:        10,
		})
		if err != nil {
			t.Fatalf("Outbox.Read = (%+v, %v)", page, err)
		}
		if len(page.Events) > 0 || time.Now().After(deadline) {
			break
		}
		cursor = page.Next
		time.Sleep(20 * time.Millisecond)
	}
	if len(page.Events) != 1 || page.Next == "" {
		t.Fatalf("Outbox.Read = (%+v, <nil>)", page)
	}

	// OutboxWatermark invariant: RotateEpoch must invalidate prior cursors with ErrEpoch.
	if err := core.Outbox.RotateEpoch(ctx); err != nil {
		if errors.Is(err, storage.ErrUnsupported) {
			t.Skip("backend does not support outbox epoch rotation")
		}
		t.Fatalf("RotateEpoch: %v", err)
	}
	if _, err := core.Outbox.Read(ctx, storage.OutboxRequest{
		BusinessLine: "bl",
		After:        page.Next,
		Kinds:        []storage.OutboxKind{storage.OutboxExecutionCompleted},
		Limit:        10,
	}); !errors.Is(err, storage.ErrEpoch) {
		t.Fatalf("Read with pre-rotation cursor = %v, want ErrEpoch", err)
	}

	// DeleteSession clears ordinary envelopes while preserving session_deleted envelopes.
	if _, err := core.Deletions.Mark(ctx, &storage.SessionTombstone{
		SessionID: sid, BusinessLine: "bl", Reason: "cleanup", RequestID: "req-del", RequestedAt: h.now(),
	}); err != nil {
		t.Fatalf("Mark: %v", err)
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

func testOptionalFastPaths(t *testing.T, factory Factory) {
	h, core := openHarness(t, factory)
	ctx := t.Context()
	pl, hasPL := core.Log.(storage.ProjectionLoader)
	lhr, hasLHR := core.Log.(storage.LiveHeadReader)
	if !hasPL && !hasLHR {
		t.Skip("backend uses base EventLog without optional single-RTT fast paths")
	}

	sid := h.sessionID("fastpath")
	scope := storage.Scope{SessionID: sid, BusinessLine: "bl", EndUser: "u1"}
	if _, err := core.Log.Append(ctx, scope, 0, nil, sessionCreatedEvent("bl", "u1")); err != nil {
		t.Fatalf("seed session: %v", err)
	}
	if _, err := core.Log.Append(ctx, scope, 1, nil, outputEvent(h.childID("eff", sid, "o1"))); err != nil {
		t.Fatalf("append event 2: %v", err)
	}

	if hasPL && pl.CoversDeletions(core.Deletions) {
		proj, err := pl.LoadProjection(ctx, sid, false, true)
		if err != nil {
			t.Fatalf("LoadProjection: %v", err)
		}
		if proj.Deleted || len(proj.Events) != 2 {
			t.Fatalf("LoadProjection = (deleted=%v, len=%d), want (false, 2)", proj.Deleted, len(proj.Events))
		}
		delta, err := pl.SyncProjection(ctx, scope, 1)
		if err != nil {
			t.Fatalf("SyncProjection: %v", err)
		}
		if delta.Deleted || !delta.AnchorOK || len(delta.Events) != 1 || delta.Events[0].GetSeq() != 2 {
			t.Fatalf("SyncProjection = (%+v), want 1 trailing event at seq 2", delta)
		}
	}

	if hasLHR && lhr.CoversDeletions(core.Deletions) {
		deleted, err := lhr.CheckLiveHead(ctx, scope, 2)
		if err != nil || deleted {
			t.Fatalf("CheckLiveHead(live, 2) = (%v, %v), want (false, nil)", deleted, err)
		}
		if _, err := lhr.CheckLiveHead(ctx, scope, 1); !errors.Is(err, storage.ErrConflict) {
			t.Fatalf("CheckLiveHead(stale, 1) err = %v, want ErrConflict", err)
		}
	}

	if _, err := core.Deletions.Mark(ctx, &storage.SessionTombstone{
		SessionID: sid, BusinessLine: "bl", Reason: "fastpath_test", RequestID: "req-fp", RequestedAt: h.now(),
	}); err != nil {
		t.Fatalf("Mark tombstone: %v", err)
	}
	if hasPL && pl.CoversDeletions(core.Deletions) {
		proj, err := pl.LoadProjection(ctx, sid, false, true)
		if err != nil || !proj.Deleted {
			t.Fatalf("LoadProjection(deleted) = (deleted=%v, err=%v), want (true, nil)", proj.Deleted, err)
		}
	}
	if hasLHR && lhr.CoversDeletions(core.Deletions) {
		deleted, err := lhr.CheckLiveHead(ctx, scope, 2)
		if err != nil || !deleted {
			t.Fatalf("CheckLiveHead(deleted) = (%v, %v), want (true, nil)", deleted, err)
		}
	}
}
