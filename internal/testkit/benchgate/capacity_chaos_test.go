package benchgate_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type countingBlobStore struct {
	mu        sync.Mutex
	data      map[string][]byte
	gets      atomic.Int64
	bytesRead atomic.Int64
	failPutN  atomic.Int64
	failDelN  atomic.Int64
	faultsOn  atomic.Bool
}

func newCountingBlobStore() *countingBlobStore {
	return &countingBlobStore{data: map[string][]byte{}}
}

type countingReader struct {
	r     io.Reader
	count *atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.count.Add(int64(n))
	return n, err
}

func (b *countingBlobStore) Put(_ context.Context, key string, r io.Reader) error {
	if b.faultsOn.Load() && b.failPutN.Add(1)%4 == 0 {
		return errors.New("chaos: transient blob put error")
	}
	raw, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	b.mu.Lock()
	b.data[key] = raw
	b.mu.Unlock()
	return nil
}

func (b *countingBlobStore) Get(_ context.Context, key string) (io.ReadCloser, error) {
	b.gets.Add(1)
	b.mu.Lock()
	raw, ok := b.data[key]
	b.mu.Unlock()
	if !ok {
		return nil, blob.ErrNotFound
	}
	return io.NopCloser(&countingReader{r: bytes.NewReader(raw), count: &b.bytesRead}), nil
}

func (b *countingBlobStore) Copy(_ context.Context, src, dst string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	raw, ok := b.data[src]
	if !ok {
		return blob.ErrNotFound
	}
	b.data[dst] = append([]byte(nil), raw...)
	return nil
}

func (b *countingBlobStore) Delete(_ context.Context, key string) error {
	if b.faultsOn.Load() && b.failDelN.Add(1)%3 == 0 {
		return errors.New("chaos: transient blob delete error")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.data[key]; !ok {
		return blob.ErrNotFound
	}
	delete(b.data, key)
	return nil
}

func (b *countingBlobStore) keys() map[string]bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make(map[string]bool, len(b.data))
	for k := range b.data {
		out[k] = true
	}
	return out
}

// TestSealedArchiveCapacityAndOOMGate 校验长历史（2000 事件）封存冷归档后的：
// 1. 热路径 Store.Load 零冷读不变量（SnapshotAnchorInvariant）；
// 2. 跨冷热边界与全量历史透明回放完整性；
// 3. 超限冷段 Fail-Closed（ErrArchiveTooLarge）且读取字节数严格受限防 OOM。
func TestSealedArchiveCapacityAndOOMGate(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	dels, log, snaps, archives := cores.Deletions, cores.Log, cores.Snapshots, cores.Archives
	blobs := newCountingBlobStore()

	store := &session.Store{
		Log: log, IDs: ids.Sequential("ev"), Clock: clk,
		Snapshots: snaps, Deletions: dels, Archives: archives, Blobs: blobs,
	}

	const (
		totalEvents = 2000
		archiveAt   = 1500
		sid         = "ses_cap_archive_2000"
	)
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "bench", EndUser: "u1", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	for i := 2; i <= totalEvents; i++ {
		if err := store.Commit(ctx, st, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec-cap", Steered: i > 2,
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "payload-block-for-capacity-gate"}}}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	manifest, ok, err := store.ArchiveSession(ctx, sid, archiveAt)
	if err != nil || !ok || manifest.ArchivedThroughSeq != archiveAt {
		t.Fatalf("ArchiveSession(%d) = (%+v, %v, %v)", archiveAt, manifest, ok, err)
	}

	// 1. Hot-path Load MUST perform 0 cold blob reads!
	blobs.gets.Store(0)
	loaded, err := store.Load(ctx, sid)
	if err != nil || loaded.Seq != totalEvents {
		t.Fatalf("Load = (seq=%d, err=%v), want seq=%d", loaded.Seq, err, totalEvents)
	}
	if got := blobs.gets.Load(); got != 0 {
		t.Fatalf("hot-path Load performed %d cold blob reads, want 0", got)
	}

	// 2. Boundary-spanning ReadHistoryPage [1451..1550] reads cold blob once and stitches contiguously.
	page, err := store.ReadHistoryPage(ctx, sid, 1450, 100)
	if err != nil || len(page) != 100 || page[0].GetSeq() != 1451 || page[99].GetSeq() != 1550 {
		t.Fatalf("boundary page = (len=%d, err=%v), want 100 [1451..1550]", len(page), err)
	}
	if got := blobs.gets.Load(); got != 1 {
		t.Fatalf("boundary ReadHistoryPage cold gets = %d, want 1", got)
	}

	// 3. Full replay [1..2000] returns exact contiguous sequence.
	full, err := store.ReadHistoryPage(ctx, sid, 0, totalEvents)
	if err != nil || len(full) != totalEvents || full[0].GetSeq() != 1 || full[totalEvents-1].GetSeq() != totalEvents {
		t.Fatalf("full replay = (len=%d, err=%v), want %d [1..%d]", len(full), err, totalEvents, totalEvents)
	}

	// 4. OOM defense: oversized cold blob MUST fail closed with ErrArchiveTooLarge without reading past limit+1.
	const tinyLimit int64 = 1024
	store.MaxArchiveSegmentBytes = tinyLimit
	// First verify declared oversized manifest fails closed with 0 blob reads.
	blobs.gets.Store(0)
	blobs.bytesRead.Store(0)
	if _, err := store.ReadHistoryPage(ctx, sid, 0, 10); !errors.Is(err, session.ErrArchiveTooLarge) {
		t.Fatalf("declared oversized err = %v, want ErrArchiveTooLarge", err)
	}
	if blobs.gets.Load() != 0 {
		t.Fatalf("declared oversized still fetched blob (%d gets)", blobs.gets.Load())
	}

	// Now raise limit above manifest.SizeBytes but replace underlying blob with 4 MiB payload -> bounded read!
	limit := manifest.SizeBytes + 64
	store.MaxArchiveSegmentBytes = limit
	blobs.mu.Lock()
	blobs.data[manifest.BlobKey] = bytes.Repeat([]byte("Z"), int(limit)+(4<<20))
	blobs.mu.Unlock()
	blobs.bytesRead.Store(0)
	if _, err := store.ReadHistoryPage(ctx, sid, 0, 10); !errors.Is(err, session.ErrArchiveTooLarge) {
		t.Fatalf("actual oversized err = %v, want ErrArchiveTooLarge", err)
	}
	if read := blobs.bytesRead.Load(); read > limit+1 {
		t.Fatalf("oversized archive read %d bytes > limit+1 (%d): OOM guard broken", read, limit+1)
	}
}

// TestChaosConcurrentArchiveAndReconcile 在并发追加、并发封存、瞬态对象存储故障、崩溃孤儿、
// 后台对账与并发墓碑清理的交错下验证零竞态、线性历史与零孤儿对象泄漏（同时覆盖内存与真实 PostgreSQL）。
func TestChaosConcurrentArchiveAndReconcile(t *testing.T) {
	runChaos := func(t *testing.T, name string, setup func(t *testing.T, blobs *countingBlobStore, clk *clock.Fake) (*session.Store, lifecycle.Deletions, storage.ArchiveStore)) {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC))
			blobs := newCountingBlobStore()
			blobs.faultsOn.Store(true)
			store, dels, ledger := setup(t, blobs, clk)
			store.ArchiveStageTTL = 5 * time.Minute

			const numSessions = 6
			sids := make([]string, numSessions)
			for i := range numSessions {
				sids[i] = fmt.Sprintf("ses-chaos-%s-%d", name, i)
				st := &session.State{SessionID: sids[i]}
				if err := store.Commit(ctx, st, &v1.Event{
					Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
						BusinessLine: "chaos", EndUser: fmt.Sprintf("u-%d", i), Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
					}},
				}); err != nil {
					t.Fatal(err)
				}
			}

			var wg sync.WaitGroup
			// Per-session appenders + archivers + simulated crash orphans.
			for i, sid := range sids {
				wg.Go(func() {
					for step := range 12 {
						st, err := store.Load(ctx, sid)
						if err != nil {
							return
						}
						_ = store.Commit(ctx, st, &v1.Event{
							Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
								ExecId: "exec-1", Steered: st.Seq > 1,
								Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: fmt.Sprintf("step-%d", step)}}}},
							}},
						})
						// Simulate occasional crashed staged upload.
						if step%4 == 0 {
							orphanKey := session.ArchiveBlobKey(sid, st.Seq)
							now := clk.Now()
							if serr := ledger.StageArchiveObject(ctx, sid, orphanKey, now, now.Add(store.ArchiveStageTTL)); serr == nil {
								_ = blobs.Put(ctx, orphanKey, bytes.NewReader([]byte("crashed-upload")))
							}
						}
					}
				})
				wg.Go(func() {
					for range 8 {
						st, err := store.Load(ctx, sid)
						if err != nil || st.Seq < 2 {
							continue
						}
						_, _, _ = store.ArchiveSession(ctx, sid, st.Seq-1)
					}
				})
				// Delete half the sessions concurrently mid-chaos.
				if i%2 == 1 {
					wg.Go(func() {
						time.Sleep(time.Duration(i+1) * time.Millisecond)
						_, _ = dels.Mark(ctx, &lifecycle.Tombstone{
							SessionID: sid, BusinessLine: "chaos", Reason: "chaos_delete", RequestedAt: clk.Now(),
						})
						_ = store.PurgeArchive(ctx, sid)
					})
				}
			}
			// Concurrent background reconciler loop.
			wg.Go(func() {
				for range 12 {
					_, _ = store.ReconcileArchiveObjects(ctx, 50)
					time.Sleep(time.Millisecond)
				}
			})
			wg.Wait()

			// Clear transient faults, finish purges on deleted sessions, advance clock past stage TTL, and reconcile to steady state!
			blobs.faultsOn.Store(false)
			for i, sid := range sids {
				if i%2 == 1 {
					if err := store.PurgeArchive(ctx, sid); err != nil {
						t.Fatalf("final PurgeArchive(%s): %v", sid, err)
					}
				}
			}
			clk.Advance(10 * time.Minute)
			for range 10 {
				n, err := store.ReconcileArchiveObjects(ctx, 200)
				if err != nil {
					t.Fatalf("steady-state ReconcileArchiveObjects: %v", err)
				}
				if n == 0 {
					break
				}
			}

			// Verify invariants:
			// 1) Every live session has linearizable full history [1..head].
			// 2) Physical blob set equals the EXACT active manifest set (zero leaks, zero deleted active blobs).
			expectedBlobs := map[string]bool{}
			for i, sid := range sids {
				if i%2 == 1 {
					if has, err := store.Archives.HasSession(ctx, sid); err != nil || has {
						t.Fatalf("deleted session %s still has archive state: has=%v err=%v", sid, has, err)
					}
					continue
				}
				loaded, err := store.Load(ctx, sid)
				if err != nil {
					t.Fatalf("live session %s Load: %v", sid, err)
				}
				full, err := store.ReadHistoryPage(ctx, sid, 0, int(loaded.Seq)+10)
				if err != nil || uint64(len(full)) != loaded.Seq {
					t.Fatalf("live session %s ReadHistoryPage = (len=%d, err=%v), want seq=%d", sid, len(full), err, loaded.Seq)
				}
				if m, ok, err := store.Archives.GetManifest(ctx, sid); err != nil {
					t.Fatalf("GetManifest(%s): %v", sid, err)
				} else if ok {
					expectedBlobs[m.BlobKey] = true
				}
			}

			actualBlobs := blobs.keys()
			if len(actualBlobs) != len(expectedBlobs) {
				t.Fatalf("physical blob count mismatch: actual=%d expected=%d", len(actualBlobs), len(expectedBlobs))
			}
			for key := range expectedBlobs {
				if !actualBlobs[key] {
					t.Fatalf("active archive blob %q missing from blob store", key)
				}
			}
			stats, hasStats, err := store.ArchiveObjectStats(ctx)
			if err != nil || !hasStats || stats.Staging != 0 || stats.Obsolete != 0 || stats.Active != int64(len(expectedBlobs)) {
				t.Fatalf("steady-state ArchiveObjectStats = (%+v, %v, %v), want active=%d staging=0 obsolete=0", stats, hasStats, err, len(expectedBlobs))
			}
		})
	}

	runChaos(t, "memory", func(t *testing.T, blobs *countingBlobStore, clk *clock.Fake) (*session.Store, lifecycle.Deletions, storage.ArchiveStore) {
		cores := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
		store := &session.Store{
			Log: cores.Log, IDs: ids.Random(), Clock: clk,
			Snapshots: cores.Snapshots, Deletions: cores.Deletions, Archives: cores.Archives, Blobs: blobs,
		}
		return store, cores.Deletions, cores.Archives
	})

	if os.Getenv("YANSHI_TEST_PG") != "" {
		runChaos(t, "postgres", func(t *testing.T, blobs *countingBlobStore, clk *clock.Fake) (*session.Store, lifecycle.Deletions, storage.ArchiveStore) {
			pool, notifier := pgtest.Fresh(t)
			log := pglog.New(pool, notifier)
			snaps := pgsnapshot.Store{Pool: pool}
			dels := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
			store := &session.Store{
				Log: log, IDs: ids.Random(), Clock: clk,
				Snapshots: snaps, Deletions: dels, Archives: log, Blobs: blobs,
			}
			return store, dels, log
		})
	}
}

// TestChaosMultiTenantAdmissionBackpressure 验证多租户并发突发流量下：
// 噪声租户触发每用户准入上限（ErrOverloaded），不影响正常租户提交，且完成后配额完整释放无泄漏。
func TestChaosMultiTenantAdmissionBackpressure(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC))
	tgt := &target.Target{
		BusinessLine: "biz", ID: "agent", Version: "1", Default: true,
		Decider: target.DeciderEndpoint{URL: "http://decider.invalid"},
	}
	targets, err := target.NewRegistry(tgt)
	if err != nil {
		t.Fatal(err)
	}
	core := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:   clk,
		IDs:     func(string) ids.Generator { return ids.Random() },
		Targets: targets,
		Blobs:   artifact.NewMemBlobs(),
		Security: wiring.SecurityOptions{
			SessionKeySecret: []byte("0123456789abcdef0123456789abcdef"),
		},
		Admission: service.AdmissionOptions{
			MaxReadyPerClass: 64,
			MaxActivePerUser: 2,
		},
	})

	// Create 8 sessions for noisy neighbor and 1 session each for 4 honest users.
	noisySIDs := make([]string, 8)
	for i := range noisySIDs {
		sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "noisy", TargetID: "agent"})
		if err != nil {
			t.Fatal(err)
		}
		noisySIDs[i] = sid
	}
	honestSIDs := make([]string, 4)
	for i := range honestSIDs {
		sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: fmt.Sprintf("honest-%d", i), TargetID: "agent"})
		if err != nil {
			t.Fatal(err)
		}
		honestSIDs[i] = sid
	}

	var noisyAccepted, noisyOverloaded, honestAccepted atomic.Int64
	var wg sync.WaitGroup
	for _, sid := range noisySIDs {
		wg.Go(func() {
			_, err := core.Service.Submit(ctx, sid, textBlocks("flood"))
			switch {
			case err == nil:
				noisyAccepted.Add(1)
			case errors.Is(err, service.ErrOverloaded):
				noisyOverloaded.Add(1)
			default:
				t.Errorf("unexpected noisy submit error: %v", err)
			}
		})
	}
	for _, sid := range honestSIDs {
		wg.Go(func() {
			if _, err := core.Service.Submit(ctx, sid, textBlocks("important")); err != nil {
				t.Errorf("honest user starved by noisy neighbor: %v", err)
				return
			}
			honestAccepted.Add(1)
		})
	}
	wg.Wait()

	if noisyAccepted.Load() != 2 || noisyOverloaded.Load() != 6 {
		t.Fatalf("noisy admission = (accepted=%d overloaded=%d), want (2, 6)", noisyAccepted.Load(), noisyOverloaded.Load())
	}
	if honestAccepted.Load() != 4 {
		t.Fatalf("honestAccepted = %d, want 4", honestAccepted.Load())
	}

	// Drain all queued items and confirm noisy neighbor's quota slots are fully released (zero leak).
	for {
		lease, err := core.Stores.Queue.Claim(ctx, "drain-worker", time.Minute, workqueue.Pool{})
		if errors.Is(err, workqueue.ErrEmpty) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := core.Stores.Queue.Release(ctx, lease, true); err != nil {
			t.Fatal(err)
		}
	}
	// Submit on a fresh session for noisy user -> must succeed now that active slots were released!
	freshNoisy, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "noisy", TargetID: "agent"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.Service.Submit(ctx, freshNoisy, textBlocks("after-drain")); err != nil {
		t.Fatalf("noisy user permanently locked after drain (slot leak): %v", err)
	}
}
