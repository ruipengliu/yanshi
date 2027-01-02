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
//   - EventLog monotonic seq & optimistic concurrency conflict rejection via SessionTx
//   - SessionTx atomic append+enqueue and admission bounds
//   - WorkQueue priority ordering, lease mutual exclusion, expiry takeover, park/release/remove
//   - SessionTx.Transact serialization, read-only SessionView confinement, and rollback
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
	t.Run("EndUserTombstoneBlocksAfterArchivePruneAndIndexDelete", func(t *testing.T) { testEndUserTombstoneAfterArchivePruneAndIndexDelete(t, factory) })
	t.Run("EndUserTombstoneSessionOnlyTxNoCachePoison", func(t *testing.T) { testEndUserTombstoneSessionOnlyTx(t, factory) })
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
		Payload: &v1.Event_EffectDispatched{
			EffectDispatched: &v1.EffectDispatched{
				EffectId: effectID, AdapterId: "output", CapabilityVersion: "1",
				Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
				Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "exec", ProposalId: "prop", ParamsJson: []byte(`{}`)}},
			},
		},
	}
}

func appendEvents(ctx context.Context, tx storage.SessionTx, scope storage.Scope, expectedSeq uint64, outbox []storage.OutboxEnvelope, wake *storage.Wake, events ...*v1.Event) (uint64, error) {
	res, err := tx.Transact(ctx, scope, func(_ context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			ExpectedSeq: expectedSeq,
			Events:      events,
			Outbox:      outbox,
			Wake:        wake,
		}, nil
	})
	return res.HeadSeq, err
}

func openHarness(t *testing.T, factory Factory) (Harness, storage.CoreStores) {
	t.Helper()
	h := factory(t)
	if h.Backend == nil {
		t.Fatal("storagetest: factory returned nil Backend")
	}
	t.Cleanup(func() { _ = h.Backend.Close(context.Background()) })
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

	head, err := appendEvents(ctx, core.SessionTx, scope, 0, nil, nil, sessionCreatedEvent("bl", "u1"), outputEvent("eff1"))
	if err != nil || head != 2 {
		t.Fatalf("Append(0, 2 events) = (%d, %v), want (2, nil)", head, err)
	}

	// Optimistic concurrency: stale expectedSeq must return ErrConflict.
	if _, err := appendEvents(ctx, core.SessionTx, scope, 1, nil, nil, outputEvent("stale")); !errors.Is(err, storage.ErrConflict) {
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
	if head, err := appendEvents(ctx, core.SessionTx, scope, 2, nil, nil, outputEvent("eff3")); err != nil || head != 3 {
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
	if _, err := appendEvents(ctx, core.SessionTx, scope1, 5, nil, &wake, sessionCreatedEvent("bl", "u1")); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("stale Append+Wake err = %v, want ErrConflict", err)
	}
	if _, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{}); !errors.Is(err, storage.ErrEmpty) {
		t.Fatalf("queue should remain empty after failed Append+Wake, got err=%v", err)
	}

	// Atomic append + enqueue succeeds for sid1.
	head, err := appendEvents(ctx, core.SessionTx, scope1, 0, nil, &wake, sessionCreatedEvent("bl", "u1"))
	if err != nil || head != 1 {
		t.Fatalf("Append+Wake(sid1) = (%d, %v), want (1, nil)", head, err)
	}

	// Admission MaxReady=1 must reject sid2 atomically without writing events.
	if _, err := appendEvents(ctx, core.SessionTx, scope2, 0, nil, &wake, sessionCreatedEvent("bl", "u2")); !errors.Is(err, storage.ErrFull) {
		t.Fatalf("over-capacity Append+Wake err = %v, want ErrFull", err)
	}
	if rows, err := core.Log.Read(ctx, sid2, 0, 0); err != nil || len(rows) != 0 {
		t.Fatalf("rejected Append+Wake leaked %d event(s), err=%v", len(rows), err)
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
	sid := h.sessionID("wake_rollback")
	scope := storage.Scope{SessionID: sid, BusinessLine: "bl", EndUser: "u"}
	wake := storage.Wake{Class: storage.WorkClass{BusinessLine: "bl", Priority: storage.PriorityInteractive}}
	env := storage.OutboxEnvelope{EnvelopeID: outboxID(sid, 1, "execution_completed"), SessionID: sid, Seq: 1, Kind: "execution_completed", BusinessLine: "bl", EndUser: "u"}
	abort := errors.New("abort session transaction")
	run := func(result error) error {
		_, err := core.SessionTx.Transact(ctx, scope, func(_ context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
			if result != nil {
				return storage.SessionCommit{}, result
			}
			return storage.SessionCommit{
				ExpectedSeq: 0,
				Events:      []*v1.Event{sessionCreatedEvent("bl", "u")},
				Outbox:      []storage.OutboxEnvelope{env},
				Wake:        &wake,
			}, nil
		})
		return err
	}
	if err := run(abort); !errors.Is(err, abort) {
		t.Fatalf("abort = %v", err)
	}
	check := func(want int) {
		t.Helper()
		events, err := core.Log.Read(ctx, sid, 0, 0)
		if err != nil || len(events) != want {
			t.Fatalf("log count = %d, want %d, err = %v", len(events), want, err)
		}
		rows, err := core.Outbox.List(ctx, "bl")
		if err != nil || len(rows) != want {
			t.Fatalf("outbox count = %d, want %d, err = %v", len(rows), want, err)
		}
	}
	check(0)
	if _, err := core.Queue.Claim(ctx, "worker", time.Minute, storage.WorkPool{}); !errors.Is(err, storage.ErrEmpty) {
		t.Fatalf("wake survived rollback: %v", err)
	}
	if err := run(nil); err != nil {
		t.Fatalf("retry = %v", err)
	}
	check(1)
	if lease, err := core.Queue.Claim(ctx, "worker", time.Minute, storage.WorkPool{}); err != nil || lease == nil || lease.SessionID != sid {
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

	if _, err := appendEvents(ctx, core.SessionTx, scope, 0, nil, nil, sessionCreatedEvent("bl", "u1")); err != nil {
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

	// 1. Atomic rollback: effect mutation + append with stale seq=0.
	_, err := core.SessionTx.Transact(ctx, scope, func(_ context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			ExpectedSeq: 0,
			Events:      []*v1.Event{outputEvent(effID)},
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
	_, err = core.SessionTx.Transact(ctx, scope, func(_ context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			ExpectedSeq: 1,
			Events:      []*v1.Event{outputEvent(effID)},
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
	})
	if err != nil {
		t.Fatalf("valid tx commit: %v", err)
	}
	events, err := core.Log.Read(ctx, sid, 1, 0)
	if err != nil || len(events) != 1 || events[0].GetEffectDispatched().GetEffectId() != effID || events[0].GetEffectDispatched().GetOutput() == nil {
		t.Fatalf("post-commit events = (%d, %v)", len(events), err)
	}

	// 3. Per-session mutual exclusion: concurrent Transact must not overlap.
	var active, maxActive atomic.Int32
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			_, _ = core.SessionTx.Transact(ctx, scope, func(_ context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
				cur := active.Add(1)
				for old := maxActive.Load(); cur > old && !maxActive.CompareAndSwap(old, cur); old = maxActive.Load() {
				}
				time.Sleep(5 * time.Millisecond)
				active.Add(-1)
				return storage.SessionCommit{}, nil
			})
		})
	}
	wg.Wait()
	if maxActive.Load() > 1 {
		t.Fatalf("concurrent Transact overlapped on same session: maxActive=%d", maxActive.Load())
	}

	// 4. Error and panic inside callback commit zero mutations.
	sidInter := h.sessionID("tx-inter")
	scopeInter := storage.Scope{SessionID: sidInter, BusinessLine: "bl", EndUser: "u1"}
	evCreated := sessionCreatedEvent("bl", "u1")
	wantErr := errors.New("explicit rollback")
	_, err = core.SessionTx.Transact(ctx, scopeInter, func(_ context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{ExpectedSeq: 0, Events: []*v1.Event{evCreated}}, wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("explicit rollback err = %v, want %v", err, wantErr)
	}
	if evts, err := core.Log.Read(ctx, sidInter, 0, 0); err != nil || len(evts) != 0 {
		t.Fatalf("events after error rollback = (%d, %v), want (0, nil)", len(evts), err)
	}
	keyPanic := storage.Key{SessionID: sidInter, EffectID: h.childID("eff", sidInter, "p1")}
	panicEffect := baseEffect
	panicEffect.Key = keyPanic
	func() {
		defer func() { _ = recover() }()
		_, _ = core.SessionTx.Transact(ctx, scopeInter, func(_ context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
			panic("simulated callback panic")
		})
	}()
	if _, err := core.Effects.Get(ctx, keyPanic); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("effect after panic err = %v, want ErrNotFound", err)
	}

	// 5. Read-only view confinement (Blocked, ArchiveSegments, GetArtifactMeta), nested tx rejection, and expired-handle rejection.
	if _, err := core.Deletions.MarkEndUser(ctx, &storage.EndUserTombstone{
		BusinessLine: "bl", EndUser: "u_blocked_owner", RequestID: "req-view-eu", RequestedAt: now,
	}); err != nil {
		t.Fatalf("MarkEndUser for view.Blocked: %v", err)
	}
	var ownArtID, otherArtID string
	if core.ArtifactMeta != nil {
		ownArtID = h.childID("art", sid, "own")
		otherSid := h.sessionID("tx-other-art")
		otherArtID = h.childID("art", otherSid, "other")
		if err := core.ArtifactMeta.Create(ctx, &storage.ArtifactMeta{
			ID: ownArtID, SessionID: sid, Name: "own.txt", MimeType: "text/plain", Size: 10, CreatedAt: now,
		}); err != nil {
			t.Fatalf("Create own artifact: %v", err)
		}
		if err := core.ArtifactMeta.Create(ctx, &storage.ArtifactMeta{
			ID: otherArtID, SessionID: otherSid, Name: "other.txt", MimeType: "text/plain", Size: 10, CreatedAt: now,
		}); err != nil {
			t.Fatalf("Create other artifact: %v", err)
		}
	}
	var leakedView storage.SessionView
	var leakedCtx context.Context
	_, err = core.SessionTx.Transact(ctx, scope, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
		leakedView = view
		leakedCtx = txCtx
		if view.Scope() != scope {
			t.Fatalf("view.Scope() = %+v, want %+v", view.Scope(), scope)
		}
		if blocked, err := view.Blocked(txCtx, storage.Scope{}); err != nil || blocked {
			t.Fatalf("view.Blocked(zero) = (%v, %v), want (false, nil)", blocked, err)
		}
		if blocked, err := view.Blocked(txCtx, storage.Scope{BusinessLine: "bl", EndUser: "u1"}); err != nil || blocked {
			t.Fatalf("view.Blocked(live owner) = (%v, %v), want (false, nil)", blocked, err)
		}
		if blocked, err := view.Blocked(txCtx, storage.Scope{BusinessLine: "bl", EndUser: "u_blocked_owner"}); err != nil || !blocked {
			t.Fatalf("view.Blocked(tombstoned owner) = (%v, %v), want (true, nil)", blocked, err)
		}
		if _, err := view.Blocked(txCtx, storage.Scope{SessionID: h.sessionID("mismatch")}); !errors.Is(err, storage.ErrInvalid) {
			t.Fatalf("view.Blocked(mismatched session) err = %v, want ErrInvalid", err)
		}
		if segs, err := view.ArchiveSegments(txCtx); err != nil || len(segs) != 0 {
			t.Fatalf("view.ArchiveSegments(empty) = (%+v, %v), want empty", segs, err)
		}
		if core.ArtifactMeta != nil {
			gotArt, err := view.GetArtifactMeta(txCtx, ownArtID)
			if err != nil || gotArt == nil || gotArt.ID != ownArtID || gotArt.SessionID != sid {
				t.Fatalf("view.GetArtifactMeta(own) = (%+v, %v)", gotArt, err)
			}
			if _, err := view.GetArtifactMeta(txCtx, otherArtID); !errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("view.GetArtifactMeta(cross-session) err = %v, want ErrNotFound", err)
			}
			if _, err := view.GetArtifactMeta(txCtx, "art_missing"); !errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("view.GetArtifactMeta(missing) err = %v, want ErrNotFound", err)
			}
		}
		if _, err := core.SessionTx.Transact(txCtx, scope, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
			return storage.SessionCommit{}, nil
		}); err == nil {
			t.Fatal("nested Transact must fail")
		}
		return storage.SessionCommit{}, nil
	})
	if err != nil {
		t.Fatalf("confinement tx err = %v", err)
	}
	if _, err := leakedView.ReadEvents(leakedCtx, 0, 0); err == nil {
		t.Fatal("expired view.ReadEvents must fail")
	}
	if _, err := leakedView.GetEffect(leakedCtx, effID); err == nil {
		t.Fatal("expired view.GetEffect must fail")
	}
	if _, err := leakedView.Blocked(leakedCtx, storage.Scope{}); err == nil {
		t.Fatal("expired view.Blocked must fail")
	}
	if _, err := leakedView.ArchiveSegments(leakedCtx); err == nil {
		t.Fatal("expired view.ArchiveSegments must fail")
	}
	if _, err := leakedView.GetArtifactMeta(leakedCtx, ownArtID); err == nil {
		t.Fatal("expired view.GetArtifactMeta must fail")
	}

	// 6. Concurrent rollback on sidA must not disturb committed mutations on sidB.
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
		_, _ = core.SessionTx.Transact(ctx, scopeA, func(_ context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
			time.Sleep(15 * time.Millisecond)
			return storage.SessionCommit{}, errors.New("abort sidA")
		})
	})
	wgIso.Go(func() {
		time.Sleep(5 * time.Millisecond)
		_, errB = core.SessionTx.Transact(ctx, scopeB, func(_ context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
			return storage.SessionCommit{
				Proposal: &storage.ProposalCommit{
					Receipt: storage.ProposalReceipt{
						SessionID:      sidB,
						ProposalID:     h.childID("prop", sidB, "b1"),
						ProposalDigest: strings.Repeat("c", 64),
						AcceptedSeq:    1,
						ResultJSON:     []byte("{}"),
						CreatedAt:      now,
					},
					Effects: []storage.Effect{effB},
				},
			}, nil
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

	if claimed, err := core.Effects.Claim(ctx, now, now.Add(time.Minute), 10); err != nil || len(claimed) != 1 || claimed[0].Key != key {
		t.Fatalf("Claim = (%+v, %v)", claimed, err)
	}
	claimed2, err := core.Effects.Claim(ctx, now, now.Add(time.Minute), 10)
	if err != nil || len(claimed2) != 0 {
		t.Fatalf("second Claim during lease = (%d, %v), want 0", len(claimed2), err)
	}
	if stats, err := core.Effects.ReconcileStats(ctx); err != nil || stats.Pending < 1 {
		t.Fatalf("ReconcileStats = (%+v, %v)", stats, err)
	}

	if _, err := core.Effects.PutProposalReceipt(ctx, storage.ProposalReceipt{
		SessionID:      sid,
		ProposalID:     propID,
		ProposalDigest: strings.Repeat("d", 64),
		AcceptedSeq:    2,
		ResultJSON:     []byte(`{"ok":true}`),
		CreatedAt:      now,
	}); err != nil {
		t.Fatalf("PutProposalReceipt: %v", err)
	}
	prop, err := core.Effects.GetProposalReceipt(ctx, sid, propID)
	if err != nil || prop.ProposalID != propID || prop.AcceptedSeq != 2 {
		t.Fatalf("GetProposalReceipt = (%+v, %v)", prop, err)
	}
	if has, err := core.Effects.HasSession(ctx, sid); err != nil || !has {
		t.Fatalf("Effects.HasSession = (%v, %v)", has, err)
	}
	if err := core.Effects.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("Effects.DeleteSession: %v", err)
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

	if _, err := appendEvents(ctx, core.SessionTx, scope, 0, nil, nil, sessionCreatedEvent("bl", "u_del")); err != nil {
		t.Fatalf("initial append: %v", err)
	}
	if _, err := core.Deletions.Get(ctx, sid); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("Deletions.Get before mark = %v, want ErrNotFound", err)
	}
	if gone, err := core.Deletions.Blocked(ctx, scope); err != nil || gone {
		t.Fatalf("Blocked before mark = (%v, %v), want (false, nil)", gone, err)
	}
	if _, err := core.Deletions.Mark(ctx, &storage.SessionTombstone{
		SessionID: sid, BusinessLine: "bl", Reason: "user_request", RequestID: "req-1", RequestedAt: h.now(),
	}); err != nil {
		t.Fatalf("Mark: %v", err)
	}
	if _, err := core.Deletions.Get(ctx, sid); err != nil {
		t.Fatalf("Deletions.Get after mark = %v, want nil", err)
	}
	if gone, err := core.Deletions.Blocked(ctx, scope); err != nil || !gone {
		t.Fatalf("Blocked after mark = (%v, %v), want (true, nil)", gone, err)
	}

	// EventLogTombstone invariant: tombstoned session must reject all writes with ErrGone.
	if _, err := appendEvents(ctx, core.SessionTx, scope, 1, nil, nil, outputEvent("dirty")); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("Append after tombstone = %v, want ErrGone", err)
	}
	wake := storage.Wake{Class: storage.WorkClass{BusinessLine: "bl", Priority: storage.PriorityInteractive}}
	if _, err := appendEvents(ctx, core.SessionTx, scope, 1, nil, &wake, outputEvent("dirty")); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("Append+Wake after tombstone = %v, want ErrGone", err)
	}
	if _, err := core.SessionTx.Transact(ctx, scope, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{}, nil
	}); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("Transact after tombstone = %v, want ErrGone", err)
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
	if _, err := core.Deletions.GetEndUser(ctx, "bl", "u_gone"); err != nil {
		t.Fatalf("GetEndUser = %v, want nil", err)
	}
	sid2 := h.sessionID("del_eu")
	scope2 := storage.Scope{SessionID: sid2, BusinessLine: "bl", EndUser: "u_gone"}
	if gone, err := core.Deletions.Blocked(ctx, scope2); err != nil || !gone {
		t.Fatalf("Blocked for erased end user = (%v, %v), want (true, nil)", gone, err)
	}
	if _, err := appendEvents(ctx, core.SessionTx, scope2, 0, nil, nil, sessionCreatedEvent("bl", "u_gone")); !errors.Is(err, storage.ErrGone) {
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
	if _, err := appendEvents(ctx, core.SessionTx, scope, 0, []storage.OutboxEnvelope{env}, nil, sessionCreatedEvent("bl", "u1")); err != nil {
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
	if _, err := appendEvents(ctx, core.SessionTx, scope, 0, nil, nil, sessionCreatedEvent("bl", "u1")); err != nil {
		t.Fatalf("seed session: %v", err)
	}
	if _, err := appendEvents(ctx, core.SessionTx, scope, 1, nil, nil, outputEvent(h.childID("eff", sid, "o1"))); err != nil {
		t.Fatalf("append event 2: %v", err)
	}

	if hasPL {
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

	if hasLHR {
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
	if hasPL {
		proj, err := pl.LoadProjection(ctx, sid, false, true)
		if err != nil || !proj.Deleted {
			t.Fatalf("LoadProjection(deleted) = (deleted=%v, err=%v), want (true, nil)", proj.Deleted, err)
		}
	}
	if hasLHR {
		deleted, err := lhr.CheckLiveHead(ctx, scope, 2)
		if err != nil || !deleted {
			t.Fatalf("CheckLiveHead(deleted) = (%v, %v), want (true, nil)", deleted, err)
		}
	}
}
