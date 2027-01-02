package traceval

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

const sealedArchiveTraceMaxSeq = 6

type archivedSegRange struct {
	from int
	to   int
}

// trackedMemBlobs 记录每个物理对象键及其覆盖的增量区间 [from..to]，供真实状态观测回放至 SealedArchive.tla。
type trackedMemBlobs struct {
	mu      sync.Mutex
	data    map[string][]byte
	rangeOf map[string]archivedSegRange
	failDel bool
}

func newTrackedMemBlobs() *trackedMemBlobs {
	return &trackedMemBlobs{data: map[string][]byte{}, rangeOf: map[string]archivedSegRange{}}
}

func (b *trackedMemBlobs) register(key string, from, to int) {
	b.mu.Lock()
	b.rangeOf[key] = archivedSegRange{from: from, to: to}
	b.mu.Unlock()
}

func (b *trackedMemBlobs) lookup(key string) (archivedSegRange, bool) {
	b.mu.Lock()
	r, ok := b.rangeOf[key]
	b.mu.Unlock()
	return r, ok
}

func (b *trackedMemBlobs) Put(_ context.Context, key string, r io.Reader) error {
	raw, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	b.mu.Lock()
	b.data[key] = raw
	b.mu.Unlock()
	return nil
}

func (b *trackedMemBlobs) Get(_ context.Context, key string) (io.ReadCloser, error) {
	b.mu.Lock()
	raw, ok := b.data[key]
	b.mu.Unlock()
	if !ok {
		return nil, blob.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}

func (b *trackedMemBlobs) Copy(_ context.Context, src, dst string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	raw, ok := b.data[src]
	if !ok {
		return blob.ErrNotFound
	}
	b.data[dst] = append([]byte(nil), raw...)
	return nil
}

func (b *trackedMemBlobs) Delete(_ context.Context, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failDel {
		return errors.New("simulated blob delete failure")
	}
	if _, ok := b.data[key]; !ok {
		return blob.ErrNotFound
	}
	delete(b.data, key)
	return nil
}

func (b *trackedMemBlobs) blobSeqs() []int {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []int
	for key := range b.data {
		if r, ok := b.rangeOf[key]; ok {
			out = append(out, r.to)
		}
	}
	sort.Ints(out)
	return out
}

func runSealedArchiveTraceScenario(
	t *testing.T,
	store *session.Store,
	log eventlog.Log,
	dels lifecycle.Deletions,
	ledger storage.ArchiveStore,
	blobs *trackedMemBlobs,
	clk *clock.Fake,
	holdWatermark func() func(),
	sid string,
) []string {
	t.Helper()
	ctx := t.Context()

	var records []string
	logicalLog := 0
	purged := false

	observe := func(action string, n int) {
		t.Helper()
		manifest, hasManifest, err := store.Archives.GetManifest(ctx, sid)
		if err != nil {
			t.Fatalf("observe(%s) GetManifest: %v", action, err)
		}
		archivedSeq := 0
		readAfter := uint64(0)
		if hasManifest {
			archivedSeq = int(manifest.ArchivedThroughSeq)
			if manifest.ArchivedThroughSeq > 0 {
				readAfter = manifest.ArchivedThroughSeq - 1
			}
		}
		hotRows, err := log.Read(ctx, sid, readAfter, 0)
		if err != nil {
			t.Fatalf("observe(%s) hot Read(after=%d): %v", action, readAfter, err)
		}
		hotSeqs := make([]int, 0, len(hotRows))
		for _, ev := range hotRows {
			hotSeqs = append(hotSeqs, int(ev.GetSeq()))
		}
		snap, err := store.Snapshots.Get(ctx, sid)
		if err != nil {
			t.Fatalf("observe(%s) Snapshots.Get: %v", action, err)
		}
		snapshotSeq := 0
		if snap != nil {
			snapshotSeq = int(snap.GetSeq())
		}
		ledgerStates := make([]string, sealedArchiveTraceMaxSeq)
		segFroms := make([]int, sealedArchiveTraceMaxSeq)
		for i := range ledgerStates {
			ledgerStates[i] = "none"
		}
		for _, obj := range manifest.Objects {
			r, ok := blobs.lookup(obj.BlobKey)
			if !ok || r.to < 1 || r.to > sealedArchiveTraceMaxSeq {
				t.Fatalf("observe(%s): untracked archive object %q", action, obj.BlobKey)
			}
			ledgerStates[r.to-1] = string(obj.State)
			segFroms[r.to-1] = r.from
		}
		for _, seg := range manifest.Segments {
			if seg.ToSeq < 1 || seg.ToSeq > sealedArchiveTraceMaxSeq {
				t.Fatalf("observe(%s): segment ToSeq %d out of range", action, seg.ToSeq)
			}
			segFroms[seg.ToSeq-1] = int(seg.FromSeq)
		}
		tomb, err := lifecycle.Deleted(ctx, dels, sid)
		if err != nil {
			t.Fatalf("observe(%s) Deleted: %v", action, err)
		}
		records = append(records, tlaRecord(
			tlaField{"action", tlaStr(action)},
			tlaField{"n", strconv.Itoa(n)},
			tlaField{"logicalLog", strconv.Itoa(logicalLog)},
			tlaField{"hotEvents", tlaIntSet(hotSeqs)},
			tlaField{"snapshotSeq", strconv.Itoa(snapshotSeq)},
			tlaField{"archivedSeq", strconv.Itoa(archivedSeq)},
			tlaField{"coldBlobs", tlaIntSet(blobs.blobSeqs())},
			tlaField{"ledger", tlaStrSeq(ledgerStates)},
			tlaField{"segFrom", tlaIntSeq(segFroms)},
			tlaField{"outboxWatermark", strconv.Itoa(int(manifest.SafeThroughSeq))},
			tlaField{"tombstone", tlaBool(tomb)},
			tlaField{"purged", tlaBool(purged)},
		))
	}

	// 1. Append 5 real events (seq 1..5) with real Outbox watermark hold/release per commit.
	st := &session.State{SessionID: sid}
	for i := 1; i <= 5; i++ {
		release := holdWatermark()
		var ev *v1.Event
		if i == 1 {
			ev = &v1.Event{
				Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
					BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
				}},
			}
		} else {
			ev = &v1.Event{
				Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
					ExecId: "exec-1", Steered: i > 2,
					Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "ev"}}}},
				}},
			}
		}
		if err := store.Commit(ctx, st, ev); err != nil {
			release()
			t.Fatal(err)
		}
		logicalLog = i
		observe("AppendEvent", 0)
		release()
		observe("AdvanceOutboxWatermark", 0)
	}

	// 2. Stage crashed segment [1..2] (n=2) then simulate uploader crash (AbortArchive).
	crashedKey := session.ArchiveBlobKey(sid, 2)
	blobs.register(crashedKey, 1, 2)
	if err := ledger.StageArchiveObject(ctx, sid, crashedKey, clk.Now(), clk.Now().Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, crashedKey, bytes.NewReader([]byte("crashed-seg-2"))); err != nil {
		t.Fatal(err)
	}
	observe("StageArchiveBlob", 2)
	observe("AbortArchive", 0)

	// 3. Stage segment 1 [1..3] (n=3) and atomically CommitStagedArchiveAndPrune (retaining anchor seq=3).
	key3 := session.ArchiveBlobKey(sid, 3)
	blobs.register(key3, 1, 3)
	if err := ledger.StageArchiveObject(ctx, sid, key3, clk.Now(), clk.Now().Add(15*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, key3, bytes.NewReader([]byte("sealed-seg-3"))); err != nil {
		t.Fatal(err)
	}
	observe("StageArchiveBlob", 3)

	snap3 := &v1.SessionSnapshot{Version: session.ProjectionVersion, SessionId: sid, Seq: 3, Created: st.Created}
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 1, ToSeq: 3, BlobKey: key3, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SizeBytes: 12, SealedAt: clk.Now(),
	}, snap3); err != nil {
		t.Fatal(err)
	}
	observe("CommitArchiveAndPrune", 0)

	// 4. Advance past crashedKey's 5m staging lease -> FenceExpiredStaging(2) & ReclaimObsoleteBlob(2).
	clk.Advance(6 * time.Minute)
	reclaimable, err := ledger.ReclaimableArchiveObjects(ctx, clk.Now(), 10)
	if err != nil || len(reclaimable) != 1 || reclaimable[0].BlobKey != crashedKey {
		t.Fatalf("ReclaimableArchiveObjects(2) = (%+v, %v)", reclaimable, err)
	}
	observe("FenceExpiredStaging", 2)
	if err := blobs.Delete(ctx, crashedKey); err != nil {
		t.Fatal(err)
	}
	if err := ledger.CompleteArchiveObjectDelete(ctx, crashedKey); err != nil {
		t.Fatal(err)
	}
	observe("ReclaimObsoleteBlob", 2)

	// 5. Incremental append segment 2 [4..4] (n=4): both segment 1 (n=3) and segment 2 (n=4) stay active!
	key4 := session.ArchiveBlobKey(sid, 4)
	blobs.register(key4, 4, 4)
	if err := ledger.StageArchiveObject(ctx, sid, key4, clk.Now(), clk.Now().Add(15*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, key4, bytes.NewReader([]byte("sealed-seg-4"))); err != nil {
		t.Fatal(err)
	}
	observe("StageArchiveBlob", 4)

	snap4 := &v1.SessionSnapshot{Version: session.ProjectionVersion, SessionId: sid, Seq: 4, Created: st.Created}
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 4, ToSeq: 4, BlobKey: key4, SHA256: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SizeBytes: 12, SealedAt: clk.Now(),
	}, snap4); err != nil {
		t.Fatal(err)
	}
	observe("CommitArchiveAndPrune", 0)

	// 6. ABA fencing proof: stage [5..5] (n=5), expire + fence + delete n=5, then delayed CommitStagedArchiveAndPrune MUST reject!
	key5 := session.ArchiveBlobKey(sid, 5)
	blobs.register(key5, 5, 5)
	if err := ledger.StageArchiveObject(ctx, sid, key5, clk.Now(), clk.Now().Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, key5, bytes.NewReader([]byte("slow-seg-5"))); err != nil {
		t.Fatal(err)
	}
	observe("StageArchiveBlob", 5)

	clk.Advance(6 * time.Minute)
	reclaim5, err := ledger.ReclaimableArchiveObjects(ctx, clk.Now(), 10)
	if err != nil || len(reclaim5) != 1 || reclaim5[0].BlobKey != key5 {
		t.Fatalf("ReclaimableArchiveObjects(5) = (%+v, %v)", reclaim5, err)
	}
	observe("FenceExpiredStaging", 5)
	if err := blobs.Delete(ctx, key5); err != nil {
		t.Fatal(err)
	}
	if err := ledger.CompleteArchiveObjectDelete(ctx, key5); err != nil {
		t.Fatal(err)
	}
	observe("ReclaimObsoleteBlob", 5)

	snap5 := &v1.SessionSnapshot{Version: session.ProjectionVersion, SessionId: sid, Seq: 5, Created: st.Created}
	if err := ledger.CommitStagedArchiveAndPrune(ctx, sid, storage.ArchiveSegment{
		FromSeq: 5, ToSeq: 5, BlobKey: key5, SHA256: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", SizeBytes: 10, SealedAt: clk.Now(),
	}, snap5); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("delayed ABA CommitStagedArchiveAndPrune = %v, want storage.ErrConflict", err)
	}
	observe("CommitArchiveAndPrune", 0)

	// 7. MarkTombstone -> JanitorPurge (fences both active segments n=3 and n=4) -> ReclaimObsoleteBlob(3) & (4).
	if _, err := dels.Mark(ctx, &lifecycle.Tombstone{
		SessionID: sid, BusinessLine: "acme", Reason: "user_request", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	observe("MarkTombstone", 0)

	if err := log.Delete(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if err := store.Snapshots.Delete(ctx, sid); err != nil {
		t.Fatal(err)
	}
	fenced, err := ledger.FenceSessionArchiveObjects(ctx, sid, clk.Now())
	if err != nil || len(fenced) != 2 {
		t.Fatalf("FenceSessionArchiveObjects = (%+v, %v), want 2 segments", fenced, err)
	}
	if err := store.Archives.DeleteSession(ctx, sid); err != nil {
		t.Fatal(err)
	}
	purged = true
	observe("JanitorPurge", 0)

	if err := blobs.Delete(ctx, key3); err != nil {
		t.Fatal(err)
	}
	if err := ledger.CompleteArchiveObjectDelete(ctx, key3); err != nil {
		t.Fatal(err)
	}
	observe("ReclaimObsoleteBlob", 3)

	if err := blobs.Delete(ctx, key4); err != nil {
		t.Fatal(err)
	}
	if err := ledger.CompleteArchiveObjectDelete(ctx, key4); err != nil {
		t.Fatal(err)
	}
	observe("ReclaimObsoleteBlob", 4)

	if len(blobs.blobSeqs()) != 0 {
		t.Fatalf("leaked cold blobs at end of trace: %v", blobs.blobSeqs())
	}
	return records
}

func TestTraceSealedArchive(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC))
	memEng := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot})
	cores := memEng.CoreStores()
	dels, log, snaps, archives := cores.Deletions, cores.Log, cores.Snapshots, cores.Archives
	blobs := newTrackedMemBlobs()
	store := &session.Store{
		Log: log, IDs: ids.Sequential("ev"), Clock: clk,
		Snapshots: snaps, Deletions: dels, Archives: archives, Blobs: blobs,
	}
	memRecords := runSealedArchiveTraceScenario(t, store, log, dels, archives, blobs, clk, memEng.HoldOutboxWatermark, "trace-arch-mem")

	// 若配置了 YANSHI_TEST_PG，同步对真实 PostgreSQL 执行完全相同的协议剧本并校验轨迹逐行等价！
	if os.Getenv("YANSHI_TEST_PG") != "" {
		ctx := t.Context()
		pool, notifier := pgtest.Fresh(t)
		pgtest.AwaitXminHorizon(t, pool)
		pgHoldWatermark := func() func() {
			holdTx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin watermark hold tx: %v", err)
			}
			var holdXID string
			if err := holdTx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&holdXID); err != nil {
				_ = holdTx.Rollback(context.Background())
				t.Fatalf("assign watermark hold xid: %v", err)
			}
			var once sync.Once
			t.Cleanup(func() {
				once.Do(func() { _ = holdTx.Rollback(context.Background()) })
			})
			return func() {
				once.Do(func() {
					if err := holdTx.Commit(ctx); err != nil {
						t.Fatalf("commit watermark hold tx: %v", err)
					}
					pgtest.AwaitXminHorizon(t, pool)
				})
			}
		}
		pgClk := clock.NewFake(time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC))
		pLog := pglog.New(pool, notifier)
		pSnaps := pgsnapshot.Store{Pool: pool}
		pDels := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
		pBlobs := newTrackedMemBlobs()
		pStore := &session.Store{
			Log: pLog, IDs: ids.Sequential("ev"), Clock: pgClk,
			Snapshots: pSnaps, Deletions: pDels, Archives: pLog, Blobs: pBlobs,
		}
		pgRecords := runSealedArchiveTraceScenario(t, pStore, pLog, pDels, pLog, pBlobs, pgClk, pgHoldWatermark, "trace-arch-pg")
		if len(pgRecords) != len(memRecords) {
			t.Fatalf("PG trace len %d != mem trace len %d", len(pgRecords), len(memRecords))
		}
		for i := range pgRecords {
			if pgRecords[i] != memRecords[i] {
				t.Fatalf("PG trace diverged from mem trace at step %d:\npg:  %s\nmem: %s", i+1, pgRecords[i], memRecords[i])
			}
		}
		writeTraceModule(t, "SealedArchiveTraceData", pgRecords)
		return
	}
	writeTraceModule(t, "SealedArchiveTraceData", memRecords)
}
