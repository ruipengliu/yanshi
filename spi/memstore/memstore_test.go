package memstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

func TestMemstoreConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storagetest.Harness {
		var mu sync.Mutex
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
		eng := memstore.New(memstore.Options{Now: nowFn})
		return storagetest.Harness{Backend: eng, Now: nowFn, Advance: advance}
	})
}

func TestMemstoreShardCollisionReentrancyAndQueueIndex(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	eng := memstore.New(memstore.Options{Now: func() time.Time { return now }})
	core := eng.CoreStores()

	// 在 Transact 回调内用同一 txCtx 写入多个不同会话的 Artifact/Snapshot（覆盖同分片桶碰撞重入场景），绝不自死锁。
	_, err := core.SessionTx.Transact(ctx, storage.Scope{SessionID: "ses_outer"}, func(txCtx context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
		for i := range 300 {
			sid := fmt.Sprintf("ses_inner_%d", i)
			if err := core.ArtifactMeta.Create(txCtx, &storage.ArtifactMeta{
				ID:        fmt.Sprintf("art_%d", i),
				SessionID: sid,
				Name:      "f.txt",
				CreatedAt: now,
			}); err != nil {
				return storage.SessionCommit{}, err
			}
			if err := core.Snapshots.Put(txCtx, &v1.SessionSnapshot{
				Version:   62,
				SessionId: sid,
				Seq:       1,
				Created:   &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"},
			}); err != nil {
				return storage.SessionCommit{}, err
			}
		}
		return storage.SessionCommit{}, nil
	})
	if err != nil {
		t.Fatalf("reentrant shard-collision Transact failed: %v", err)
	}

	// 验证 memQueue O(1) 索引在 Enqueue / Park / Release / Remove 及快照导入后保持完全一致。
	cls := storage.WorkClass{BusinessLine: "acme", Priority: storage.PriorityBackground}
	for i := range 10 {
		if err := core.Queue.Enqueue(ctx, fmt.Sprintf("q_%d", i), cls); err != nil {
			t.Fatalf("Enqueue q_%d: %v", i, err)
		}
	}
	l0, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
	if err != nil || l0.SessionID != "q_0" {
		t.Fatalf("Claim q_0 = (%+v, %v)", l0, err)
	}
	if err := core.Queue.Park(ctx, l0, now.Add(time.Hour)); err != nil {
		t.Fatalf("Park q_0: %v", err)
	}
	if err := core.Queue.Remove(ctx, "q_5"); err != nil {
		t.Fatalf("Remove q_5: %v", err)
	}
	l1, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
	if err != nil || l1.SessionID != "q_1" {
		t.Fatalf("Claim q_1 = (%+v, %v)", l1, err)
	}
	if err := core.Queue.Release(ctx, l1, true); err != nil {
		t.Fatalf("Release done q_1: %v", err)
	}
	contains := core.Queue.(interface {
		Contains(context.Context, string) (bool, error)
	}).Contains
	if has, err := contains(ctx, "q_1"); err != nil || has {
		t.Fatalf("Contains q_1 after release done = (%v, %v), want false", has, err)
	}
	if has, err := contains(ctx, "q_5"); err != nil || has {
		t.Fatalf("Contains q_5 after remove = (%v, %v), want false", has, err)
	}
	if has, err := contains(ctx, "q_0"); err != nil || !has {
		t.Fatalf("Contains q_0 after park = (%v, %v), want true", has, err)
	}
	// Release with done=false rotates q_2 to tail; verify subsequent claims preserve FIFO order and index consistency.
	l2, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
	if err != nil || l2.SessionID != "q_2" {
		t.Fatalf("Claim q_2 = (%+v, %v)", l2, err)
	}
	if err := core.Queue.Release(ctx, l2, false); err != nil {
		t.Fatalf("Release requeue q_2: %v", err)
	}
	l3, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
	if err != nil || l3.SessionID != "q_3" {
		t.Fatalf("Claim q_3 = (%+v, %v)", l3, err)
	}
	if err := core.Queue.Remove(ctx, "q_2"); err != nil {
		t.Fatalf("Remove rotated q_2: %v", err)
	}
	if has, err := contains(ctx, "q_2"); err != nil || has {
		t.Fatalf("Contains q_2 after remove = (%v, %v), want false", has, err)
	}

	// 验证快照导入后重建的队列索引精确保留原有会话且支持 O(1) Remove。
	raw, err := eng.ExportSnapshot()
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	eng2 := memstore.New(memstore.Options{Now: func() time.Time { return now }})
	if err := eng2.ImportSnapshot(raw); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	contains2 := eng2.CoreStores().Queue.(interface {
		Contains(context.Context, string) (bool, error)
	}).Contains
	if has, err := contains2(ctx, "q_9"); err != nil || !has {
		t.Fatalf("Contains q_9 after ImportSnapshot = (%v, %v), want true", has, err)
	}
	if err := eng2.CoreStores().Queue.Remove(ctx, "q_9"); err != nil {
		t.Fatalf("Remove q_9 after ImportSnapshot: %v", err)
	}
	if has, err := contains2(ctx, "q_9"); err != nil || has {
		t.Fatalf("Contains q_9 after Remove = (%v, %v), want false", has, err)
	}
}

type countingJournal struct {
	mu            sync.Mutex
	appends       int64
	compacts      int64
	lsn           uint64
	shouldCompact bool
	compactErr    error
}

func (j *countingJournal) Append(uint8, []byte) error {
	j.mu.Lock()
	j.appends++
	j.lsn++
	j.mu.Unlock()
	return nil
}

func (j *countingJournal) ShouldCompact() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.shouldCompact
}

func (j *countingJournal) CurrentLSN() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.lsn
}

func (j *countingJournal) Compact(uint64, []byte) error {
	j.mu.Lock()
	j.compacts++
	err := j.compactErr
	j.mu.Unlock()
	return err
}

func (j *countingJournal) Err() error   { return nil }
func (j *countingJournal) Close() error { return nil }

func (j *countingJournal) counts() (appends, compacts int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.appends, j.compacts
}

func TestMemstoreNoOpOperationsSkipWAL(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	j := &countingJournal{}
	eng := memstore.New(memstore.Options{Now: nowFn, Journal: j})
	core := eng.CoreStores()

	assertZeroAppends := func(name string) {
		t.Helper()
		if got, _ := j.counts(); got != 0 {
			t.Fatalf("%s triggered %d WAL append(s), want 0", name, got)
		}
	}

	if objs, err := core.Archives.ReclaimableArchiveObjects(ctx, now, 100); err != nil || len(objs) != 0 {
		t.Fatalf("ReclaimableArchiveObjects(empty) = (%+v, %v)", objs, err)
	}
	assertZeroAppends("ReclaimableArchiveObjects(empty)")

	if objs, err := core.Archives.FenceSessionArchiveObjects(ctx, "ses_empty", now); err != nil || len(objs) != 0 {
		t.Fatalf("FenceSessionArchiveObjects(empty) = (%+v, %v)", objs, err)
	}
	assertZeroAppends("FenceSessionArchiveObjects(empty)")

	if err := core.Archives.DeleteSession(ctx, "ses_empty"); err != nil {
		t.Fatalf("Archives.DeleteSession(empty): %v", err)
	}
	assertZeroAppends("Archives.DeleteSession(empty)")

	if err := core.Outbox.Maintain(ctx, nowFn, 100); err != nil {
		t.Fatalf("Outbox.Maintain(empty): %v", err)
	}
	assertZeroAppends("Outbox.Maintain(empty)")

	if err := core.Outbox.DeleteSession(ctx, "ses_empty"); err != nil {
		t.Fatalf("Outbox.DeleteSession(empty): %v", err)
	}
	assertZeroAppends("Outbox.DeleteSession(empty)")

	if err := core.Log.Delete(ctx, "ses_empty"); err != nil {
		t.Fatalf("Log.Delete(empty): %v", err)
	}
	assertZeroAppends("Log.Delete(empty)")

	if err := core.Effects.DeleteSession(ctx, "ses_empty"); err != nil {
		t.Fatalf("Effects.DeleteSession(empty): %v", err)
	}
	assertZeroAppends("Effects.DeleteSession(empty)")

	if err := core.Snapshots.Delete(ctx, "ses_empty"); err != nil {
		t.Fatalf("Snapshots.Delete(empty): %v", err)
	}
	assertZeroAppends("Snapshots.Delete(empty)")

	if err := core.InputIndex.DeleteSession(ctx, "ses_empty"); err != nil {
		t.Fatalf("InputIndex.DeleteSession(empty): %v", err)
	}
	assertZeroAppends("InputIndex.DeleteSession(empty)")

	if err := core.Interactions.DeleteSession(ctx, "ses_empty"); err != nil {
		t.Fatalf("Interactions.DeleteSession(empty): %v", err)
	}
	assertZeroAppends("Interactions.DeleteSession(empty)")

	if err := core.ArtifactMeta.BlockSession(ctx, "ses_empty", now); err != nil {
		t.Fatalf("ArtifactMeta.BlockSession(empty): %v", err)
	}
	assertZeroAppends("ArtifactMeta.BlockSession(empty)")

	if err := core.ArtifactMeta.Delete(ctx, "ses_empty", "art_none"); err != nil {
		t.Fatalf("ArtifactMeta.Delete(empty): %v", err)
	}
	assertZeroAppends("ArtifactMeta.Delete(empty)")

	if err := core.Index.Delete(ctx, "alice", "ses_empty"); err != nil {
		t.Fatalf("Index.Delete(empty): %v", err)
	}
	assertZeroAppends("Index.Delete(empty)")

	if err := core.Queue.Remove(ctx, "ses_empty"); err != nil {
		t.Fatalf("Queue.Remove(empty): %v", err)
	}
	assertZeroAppends("Queue.Remove(empty)")

	if ids, err := core.Nodes.DeleteScope(ctx, storage.NodeScope{BusinessLine: "acme", EndUser: "nobody"}); err != nil || len(ids) != 0 {
		t.Fatalf("Nodes.DeleteScope(empty) = (%v, %v)", ids, err)
	}
	assertZeroAppends("Nodes.DeleteScope(empty)")

	if err := core.Inbox.Remove(ctx, "nobody", "node-1", "call-1"); err != nil {
		t.Fatalf("Inbox.Remove(empty): %v", err)
	}
	assertZeroAppends("Inbox.Remove(empty)")

	if err := core.Inbox.RemoveSession(ctx, "nobody", "ses_empty"); err != nil {
		t.Fatalf("Inbox.RemoveSession(empty): %v", err)
	}
	assertZeroAppends("Inbox.RemoveSession(empty)")

	// Stage a non-expired archive object (1 append), then ReclaimableArchiveObjects must write 0 WAL frames.
	if err := core.Archives.StageArchiveObject(ctx, "ses_live", "archives/live/1.yseg", now, now.Add(10*time.Minute)); err != nil {
		t.Fatalf("StageArchiveObject: %v", err)
	}
	before, _ := j.counts()
	if objs, err := core.Archives.ReclaimableArchiveObjects(ctx, now.Add(time.Minute), 100); err != nil || len(objs) != 0 {
		t.Fatalf("ReclaimableArchiveObjects(unexpired) = (%+v, %v)", objs, err)
	}
	if after, _ := j.counts(); after != before {
		t.Fatalf("ReclaimableArchiveObjects(unexpired) appended %d frames, want 0", after-before)
	}

	// Write 1 outbox envelope, record checkpoint once, then repeated Maintain within retention must write 0 WAL frames.
	sid := "ses_outbox_noop"
	scope := storage.Scope{SessionID: sid, BusinessLine: "acme", EndUser: "alice"}
	env := storage.OutboxEnvelope{
		EnvelopeID:   storage.OutboxID(sid, 1, storage.OutboxExecutionCompleted),
		BusinessLine: "acme",
		EndUser:      "alice",
		SessionID:    sid,
		Seq:          1,
		Kind:         storage.OutboxExecutionCompleted,
	}
	if _, err := core.SessionTx.Transact(ctx, scope, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			ExpectedSeq: 0,
			Events:      []*v1.Event{{Id: "e1", Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"}}}},
			Outbox:      []storage.OutboxEnvelope{env},
		}, nil
	}); err != nil {
		t.Fatalf("Transact outbox seed: %v", err)
	}
	if err := core.Outbox.Maintain(ctx, nowFn, 100); err != nil {
		t.Fatalf("Outbox.Maintain 1: %v", err)
	}
	before, _ = j.counts()
	for range 5 {
		if err := core.Outbox.Maintain(ctx, func() time.Time { return now.Add(time.Hour) }, 100); err != nil {
			t.Fatalf("Outbox.Maintain repeat: %v", err)
		}
	}
	if after, _ := j.counts(); after != before {
		t.Fatalf("repeated no-op Outbox.Maintain appended %d frames, want 0", after-before)
	}
}

func TestMemstoreCompactErrorCallbackLoggerAndBackoff(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	injectedErr := errors.New("injected compact I/O failure")
	j := &countingJournal{shouldCompact: true, compactErr: injectedErr}

	var logBuf bytes.Buffer
	var errCount atomic.Int32
	var lastErr atomic.Value
	eng := memstore.New(memstore.Options{
		Now:     func() time.Time { return now },
		Journal: j,
		Logger:  slog.New(slog.NewJSONHandler(&logBuf, nil)),
		OnCompactError: func(err error) {
			errCount.Add(1)
			lastErr.Store(err)
		},
	})
	core := eng.CoreStores()

	writeOne := func(i int) {
		t.Helper()
		if _, err := core.Index.Put(ctx, &storage.SessionRecord{
			ID:           fmt.Sprintf("ses_compact_%04d", i),
			BusinessLine: "acme",
			EndUser:      "alice-secret-pii",
			CreatedAt:    now,
			LastInputAt:  now,
		}); err != nil {
			t.Fatalf("Index.Put %d: %v", i, err)
		}
	}

	// LSN 1 triggers first compaction failure -> backoff window advances to 1 + 64 = 65.
	writeOne(1)
	if _, compacts := j.counts(); compacts != 1 {
		t.Fatalf("compacts at LSN 1 = %d, want 1", compacts)
	}
	if errCount.Load() != 1 {
		t.Fatalf("OnCompactError count = %d, want 1", errCount.Load())
	}
	if got, _ := lastErr.Load().(error); !errors.Is(got, injectedErr) {
		t.Fatalf("OnCompactError got = %v, want %v", got, injectedErr)
	}
	if !errors.Is(eng.LastCompactError(), injectedErr) {
		t.Fatalf("LastCompactError = %v, want %v", eng.LastCompactError(), injectedErr)
	}
	if !strings.Contains(logBuf.String(), "storage_compact_failed") {
		t.Fatalf("expected structured error log with storage_compact_failed, got %q", logBuf.String())
	}
	if strings.Contains(logBuf.String(), "alice-secret-pii") {
		t.Fatalf("compact error log leaked PII: %q", logBuf.String())
	}

	// LSN 2..64 stay within backoff window -> 0 additional Compact retries.
	for i := 2; i <= 64; i++ {
		writeOne(i)
	}
	if _, compacts := j.counts(); compacts != 1 {
		t.Fatalf("compacts during 1st backoff window = %d, want 1", compacts)
	}

	// LSN 65 triggers 2nd retry (still failing) -> backoff doubles to 65 + 128 = 193.
	writeOne(65)
	if _, compacts := j.counts(); compacts != 2 || errCount.Load() != 2 {
		t.Fatalf("at LSN 65: compacts=%d errCount=%d, want (2, 2)", compacts, errCount.Load())
	}
	for i := 66; i <= 192; i++ {
		writeOne(i)
	}
	if _, compacts := j.counts(); compacts != 2 {
		t.Fatalf("compacts during 2nd backoff window = %d, want 2", compacts)
	}

	// Clear fault before LSN 193 -> retry succeeds and resets backoff completely.
	j.mu.Lock()
	j.compactErr = nil
	j.mu.Unlock()
	writeOne(193)
	if _, compacts := j.counts(); compacts != 3 || errCount.Load() != 2 {
		t.Fatalf("at LSN 193 recovery: compacts=%d errCount=%d, want (3, 2)", compacts, errCount.Load())
	}
	if eng.LastCompactError() != nil {
		t.Fatalf("LastCompactError after recovery = %v, want nil", eng.LastCompactError())
	}

	// Next write immediately compacts again because backoff was reset.
	writeOne(194)
	if _, compacts := j.counts(); compacts != 4 {
		t.Fatalf("compacts after backoff reset = %d, want 4", compacts)
	}
}

func TestMemstoreQueueDoublyLinkedListStressAndFairness(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	eng := memstore.New(memstore.Options{Now: func() time.Time { return now }})
	q := eng.CoreStores().Queue
	cls := storage.WorkClass{BusinessLine: "acme", Priority: storage.PriorityBackground}

	const total = 400
	expectedOrder := make([]string, 0, total)
	for i := range total {
		sid := fmt.Sprintf("q_%04d", i)
		if err := q.Enqueue(ctx, sid, cls); err != nil {
			t.Fatalf("Enqueue %s: %v", sid, err)
		}
		expectedOrder = append(expectedOrder, sid)
	}

	// Remove head, tail, middle, and scattered entries to exercise all unlink pointer cases.
	removed := map[string]bool{}
	removeIDs := []string{"q_0000", fmt.Sprintf("q_%04d", total-1)}
	for i := 3; i < total-1; i += 3 {
		removeIDs = append(removeIDs, fmt.Sprintf("q_%04d", i))
	}
	for _, sid := range removeIDs {
		if err := q.Remove(ctx, sid); err != nil {
			t.Fatalf("Remove %s: %v", sid, err)
		}
		removed[sid] = true
	}
	remaining := make([]string, 0, total-len(removed))
	for _, sid := range expectedOrder {
		if !removed[sid] {
			remaining = append(remaining, sid)
		}
	}

	// Claim and Release(done=false) first 40 items -> must rotate strictly to tail in FIFO order.
	const rotateN = 40
	for i := range rotateN {
		lease, err := q.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
		if err != nil {
			t.Fatalf("Claim rotate %d: %v", i, err)
		}
		if lease.SessionID != remaining[i] {
			t.Fatalf("rotate Claim %d = %s, want %s", i, lease.SessionID, remaining[i])
		}
		if err := q.Release(ctx, lease, false); err != nil {
			t.Fatalf("Release(done=false) %s: %v", lease.SessionID, err)
		}
	}
	wantFIFO := append(append([]string(nil), remaining[rotateN:]...), remaining[:rotateN]...)

	// Claim and Park first 10 items of wantFIFO, then drain all remaining items in exact FIFO order.
	const parkN = 10
	parked := wantFIFO[:parkN]
	for i, sid := range parked {
		lease, err := q.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
		if err != nil || lease.SessionID != sid {
			t.Fatalf("Claim park %d = (%+v, %v), want %s", i, lease, err, sid)
		}
		if err := q.Park(ctx, lease, now.Add(time.Hour)); err != nil {
			t.Fatalf("Park %s: %v", sid, err)
		}
	}
	for i, sid := range wantFIFO[parkN:] {
		lease, err := q.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
		if err != nil || lease.SessionID != sid {
			t.Fatalf("FIFO drain %d = (%+v, %v), want %s", i, lease, err, sid)
		}
		if err := q.Release(ctx, lease, true); err != nil {
			t.Fatalf("Release(done=true) %s: %v", sid, err)
		}
	}
	if _, err := q.Claim(ctx, "w1", time.Minute, storage.WorkPool{}); !errors.Is(err, storage.ErrEmpty) {
		t.Fatalf("Claim after drain = %v, want ErrEmpty", err)
	}

	// Snapshot round-trip preserves parked items in FIFO order.
	raw, err := eng.ExportSnapshot()
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	later := now.Add(2 * time.Hour)
	eng2 := memstore.New(memstore.Options{Now: func() time.Time { return later }})
	if err := eng2.ImportSnapshot(raw); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	for i, sid := range parked {
		lease, err := eng2.CoreStores().Queue.Claim(ctx, "w2", time.Minute, storage.WorkPool{})
		if err != nil || lease.SessionID != sid {
			t.Fatalf("parked wake drain %d = (%+v, %v), want %s", i, lease, err, sid)
		}
		if err := eng2.CoreStores().Queue.Release(ctx, lease, true); err != nil {
			t.Fatalf("Release parked %s: %v", sid, err)
		}
	}
}

func TestMemstoreSnapshotPutBlockedByEndUserTombstone(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	j := &countingJournal{}
	eng := memstore.New(memstore.Options{Now: func() time.Time { return now }, Journal: j})
	core := eng.CoreStores()

	// Activate EndUser tombstone for ("acme", "alice") with NO session/log row present.
	if _, err := core.Deletions.MarkEndUser(ctx, &storage.EndUserTombstone{
		BusinessLine: "acme",
		EndUser:      "alice",
		RequestID:    "req-eu-snap",
		RequestedAt:  now,
	}); err != nil {
		t.Fatalf("MarkEndUser: %v", err)
	}
	beforeAppends, _ := j.counts()

	// Attempting to write a snapshot belonging to erased EndUser must silently drop (no resurrection, 0 WAL writes).
	sid := "ses_resurrect_eu"
	if err := core.Snapshots.Put(ctx, &v1.SessionSnapshot{
		Version:   62,
		SessionId: sid,
		Seq:       3,
		Created:   &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"},
	}); err != nil {
		t.Fatalf("Snapshots.Put under EndUser tombstone = %v, want nil", err)
	}
	if afterAppends, _ := j.counts(); afterAppends != beforeAppends {
		t.Fatalf("blocked Snapshots.Put wrote %d WAL frames, want 0", afterAppends-beforeAppends)
	}
	if eng.HasSnapshot(sid) {
		t.Fatal("HasSnapshot = true after blocked EndUser Put, want false")
	}
	if got, err := core.Snapshots.Get(ctx, sid); err != nil || got != nil {
		t.Fatalf("Snapshots.Get after blocked EndUser Put = (%v, %v), want (nil, nil)", got, err)
	}

	// Unrelated live EndUser snapshot succeeds normally.
	sidLive := "ses_live_bob"
	if err := core.Snapshots.Put(ctx, &v1.SessionSnapshot{
		Version:   62,
		SessionId: sidLive,
		Seq:       1,
		Created:   &v1.SessionCreated{BusinessLine: "acme", EndUser: "bob"},
	}); err != nil {
		t.Fatalf("Snapshots.Put for live user: %v", err)
	}
	if got, err := core.Snapshots.Get(ctx, sidLive); err != nil || got == nil || got.GetSeq() != 1 {
		t.Fatalf("Snapshots.Get(live) = (%v, %v), want seq=1", got, err)
	}
}
