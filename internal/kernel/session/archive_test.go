package session_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
	"google.golang.org/protobuf/proto"
)

func TestSealedArchivePruneHydrateCorruptAndPurge(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	dels, log, snaps, archives := cores.Deletions, cores.Log, cores.Snapshots, cores.Archives
	blobs := artifact.NewMemBlobs()

	store := &session.Store{
		Log:       log,
		SessionTx: cores.SessionTx,
		IDs:       ids.Sequential("ev"),
		Clock:     clk,
		Snapshots: snaps,
		Deletions: dels,
		Archives:  archives,
		Blobs:     blobs,
	}

	sid := "sess-arch-1"
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme",
			EndUser:      "alice",
			Target:       &v1.TargetRef{TargetId: "t1", Version: "1"},
		}},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: "exec-1",
			Input:  []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "msg-0"}}}},
		}},
	}); err != nil {
		t.Fatalf("accept: %v", err)
	}
	for i := range 5 {
		if err := store.Commit(ctx, st, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId:  "exec-1",
				Steered: true,
				Input:   []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "msg-" + string(rune('a'+i))}}}},
			}},
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if st.Seq != 7 {
		t.Fatalf("Seq = %d, want 7", st.Seq)
	}

	// 封存前 5 条事件（保留 seq=5 单条锚点 + seq=6,7 热尾）。
	manifest, archived, err := store.ArchiveSession(ctx, sid, 5)
	if err != nil || !archived {
		t.Fatalf("ArchiveSession = (%+v, %v, %v)", manifest, archived, err)
	}
	if manifest.ArchivedThroughSeq != 5 || len(manifest.Segments) != 1 || manifest.Segments[0].BlobKey == "" || len(manifest.Segments[0].SHA256) != 64 {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}
	seg0 := manifest.Segments[0]

	// 1. 热库应已裁剪 seq < 5，仅保留 seq=5,6,7。
	if _, err := log.Read(ctx, sid, 0, 100); !errors.Is(err, storage.ErrInvalidPage) {
		t.Fatalf("hot Read(after=0) after prune = %v, want ErrInvalidPage", err)
	}
	hot, err := log.Read(ctx, sid, 4, 100)
	if err != nil {
		t.Fatalf("hot Read(after=4): %v", err)
	}
	if len(hot) != 3 || hot[0].GetSeq() != 5 || hot[2].GetSeq() != 7 {
		t.Fatalf("hot events after prune = %d (first=%d), want 3 starting at 5", len(hot), hot[0].GetSeq())
	}

	// 2. 常规 Load 必须从快照 + 热尾无感恢复，且后续追加仍能按 seq=7 推进到 8。
	loaded, err := store.Load(ctx, sid)
	if err != nil || loaded.Seq != 7 || loaded.Created.GetEndUser() != "alice" {
		t.Fatalf("Load after archive = (seq=%d, user=%q, err=%v)", loaded.Seq, loaded.Created.GetEndUser(), err)
	}
	if err := store.Commit(ctx, loaded, &v1.Event{
		Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId:  "exec-1",
			Steered: true,
			Input:   []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "after-archive"}}}},
		}},
	}); err != nil || loaded.Seq != 8 {
		t.Fatalf("append after archive: seq=%d err=%v", loaded.Seq, err)
	}

	// 3. ReadHistoryPage(after=0) 透明拼接冷段 [1..5] 与热尾 [6..8]。
	full, err := store.ReadHistoryPage(ctx, sid, 0, 100)
	if err != nil {
		t.Fatalf("ReadHistoryPage full: %v", err)
	}
	if len(full) != 8 || full[0].GetSeq() != 1 || full[7].GetSeq() != 8 {
		t.Fatalf("hydrated full history len=%d (first=%d last=%d), want 8 [1..8]", len(full), full[0].GetSeq(), full[len(full)-1].GetSeq())
	}
	// 分页跨越冷热边界：after=3, limit=4 -> seq 4,5,6,7。
	cross, err := store.ReadHistoryPage(ctx, sid, 3, 4)
	if err != nil || len(cross) != 4 || cross[0].GetSeq() != 4 || cross[3].GetSeq() != 7 {
		t.Fatalf("cross-boundary page = len %d err=%v", len(cross), err)
	}

	// 4. 篡改冷对象存储后，ReadHistoryPage 必须 Fail-Closed 返回 ErrArchiveCorrupt。
	if err := blobs.Put(ctx, seg0.BlobKey, bytes.NewReader([]byte("tampered-bytes"))); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReadHistoryPage(ctx, sid, 0, 10); !errors.Is(err, session.ErrArchiveCorrupt) {
		t.Fatalf("corrupt archive read = %v, want ErrArchiveCorrupt", err)
	}

	// 5. PurgeArchive 彻底删除冷对象与清单；且已标墓碑的会话无法再归档。
	if err := store.PurgeArchive(ctx, sid); err != nil {
		t.Fatalf("PurgeArchive: %v", err)
	}
	if _, ok, err := archives.GetManifest(ctx, sid); err != nil || ok {
		t.Fatalf("manifest still exists after purge: ok=%v err=%v", ok, err)
	}
	if _, err := dels.Mark(ctx, &lifecycle.Tombstone{
		SessionID: sid, BusinessLine: "acme", Reason: "end_user", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ArchiveSession(ctx, sid, 8); !errors.Is(err, storage.ErrGone) && !errors.Is(err, session.ErrArchiveCorrupt) {
		t.Fatalf("archive on tombstoned session = %v, want ErrGone/ErrArchiveCorrupt", err)
	}
}

type lostArchiveReply struct{ storage.ArchiveStore }

func (l lostArchiveReply) CommitStagedArchiveAndPrune(ctx context.Context, sessionID string, seg storage.ArchiveSegment, snap *v1.SessionSnapshot) error {
	if err := l.ArchiveStore.CommitStagedArchiveAndPrune(ctx, sessionID, seg, snap); err != nil {
		return err
	}
	return context.DeadlineExceeded
}

func TestArchiveLostCommitReply(t *testing.T) {
	ctx := t.Context()
	cores := memstore.New(memstore.Options{CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	log, archives := cores.Log, cores.Archives
	blobs := artifact.NewMemBlobs()
	store := session.Store{Log: log, SessionTx: cores.SessionTx, Archives: lostArchiveReply{archives}, Blobs: blobs, Clock: clock.Real{}, IDs: ids.Sequential("ev")}
	const sid = "lost-reply"
	if err := store.Commit(ctx, &session.State{SessionID: sid},
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user", Target: &v1.TargetRef{TargetId: "t", Version: "1"}}}},
		&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: "effect", AdapterId: "adapter", CapabilityId: "capability", CapabilityVersion: "1", ProjectionSha256: "projection"}}},
	); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ArchiveSession(ctx, sid, 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost reply: %v", err)
	}
	m, changed, err := store.ArchiveSession(ctx, sid, 2)
	if err != nil || changed || len(m.Segments) != 1 || m.Segments[0].BlobKey == session.ArchiveBlobKey(sid, 2) {
		t.Fatal("unsafe archive retry")
	}
	if rows, err := store.ReadHistoryPage(ctx, sid, 0, 0); err != nil || len(rows) != 2 {
		t.Fatalf("lost committed segment: %v", err)
	}
	rc, err := blobs.Get(ctx, m.Segments[0].BlobKey)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	raw, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	seg := new(v1.SealedArchiveSegment)
	if err := proto.Unmarshal(raw, seg); err != nil {
		t.Fatal(err)
	}
	ds := seg.GetEffectDisclosures()
	if len(ds) != 1 || ds[0].GetCapabilityId() != "capability" || ds[0].GetProjectionSha256() != "projection" {
		t.Fatal("invalid disclosure digest")
	}
}

type trackingBlobStore struct {
	*customErrBlobStore
	gets map[string]int
}

func (b *trackingBlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	b.gets[key]++
	return b.customErrBlobStore.Get(ctx, key)
}

func TestArchiveIncrementalMultiSegmentZeroRewriteAndBinarySearch(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 6, 4, 12, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	blobs := &trackingBlobStore{
		customErrBlobStore: &customErrBlobStore{data: map[string][]byte{}},
		gets:               map[string]int{},
	}
	store := &session.Store{
		Log: cores.Log, SessionTx: cores.SessionTx, IDs: ids.Sequential("ev"), Clock: clk,
		Snapshots: cores.Snapshots, Deletions: cores.Deletions,
		Archives: cores.Archives, Blobs: blobs,
	}

	sid := "ses-multi-seg"
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 15; i++ {
		if err := store.Commit(ctx, st, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec-1", Steered: i > 1,
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "payload-" + string(rune('A'+i))}}}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. 分三次增量封存 [1..5]、[6..10]、[11..15]，验证后两次封存零旧冷段回读。
	m1, ok, err := store.ArchiveSession(ctx, sid, 5)
	if err != nil || !ok || len(m1.Segments) != 1 {
		t.Fatalf("ArchiveSession(5) = (%+v, %v, %v)", m1, ok, err)
	}
	seg1Key := m1.Segments[0].BlobKey
	blobs.gets = map[string]int{}

	m2, ok, err := store.ArchiveSession(ctx, sid, 10)
	if err != nil || !ok || len(m2.Segments) != 2 {
		t.Fatalf("ArchiveSession(10) = (%+v, %v, %v)", m2, ok, err)
	}
	if blobs.gets[seg1Key] != 0 {
		t.Fatalf("incremental archive(10) re-read old segment %q %d times, want 0", seg1Key, blobs.gets[seg1Key])
	}
	seg2Key := m2.Segments[1].BlobKey
	blobs.gets = map[string]int{}

	m3, ok, err := store.ArchiveSession(ctx, sid, 15)
	if err != nil || !ok || len(m3.Segments) != 3 {
		t.Fatalf("ArchiveSession(15) = (%+v, %v, %v)", m3, ok, err)
	}
	if blobs.gets[seg1Key] != 0 || blobs.gets[seg2Key] != 0 {
		t.Fatalf("incremental archive(15) re-read old segments: gets=%v", blobs.gets)
	}
	seg3Key := m3.Segments[2].BlobKey

	// 2. 二分定位仅读取中段 [6..10] 内的页 (after=6, limit=3 -> seq 7,8,9)，绝不加载段 1 或段 3。
	blobs.gets = map[string]int{}
	mid, err := store.ReadHistoryPage(ctx, sid, 6, 3)
	if err != nil || len(mid) != 3 || mid[0].GetSeq() != 7 || mid[2].GetSeq() != 9 {
		t.Fatalf("middle segment page = (%d, %v)", len(mid), err)
	}
	if blobs.gets[seg1Key] != 0 || blobs.gets[seg2Key] != 1 || blobs.gets[seg3Key] != 0 {
		t.Fatalf("binary search segment reads = %v, want only seg2=1", blobs.gets)
	}

	// 3. 自动拆段：限制 MaxArchiveSegmentBytes 迫使单次 ArchiveSession 自动切分为多段。
	sidSplit := "ses-auto-split"
	st2 := &session.State{SessionID: sidSplit}
	if err := store.Commit(ctx, st2, &v1.Event{
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	bigText := string(bytes.Repeat([]byte("X"), 600))
	for i := 1; i <= 6; i++ {
		if err := store.Commit(ctx, st2, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec-1", Steered: i > 1,
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: bigText}}}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	store.MaxArchiveSegmentBytes = 1500
	ms, ok, err := store.ArchiveSession(ctx, sidSplit, 6)
	if err != nil || !ok || len(ms.Segments) < 3 {
		t.Fatalf("auto-split ArchiveSession = (segs=%d, ok=%v, err=%v), want >= 3 segments", len(ms.Segments), ok, err)
	}
	full, err := store.ReadHistoryPage(ctx, sidSplit, 0, 100)
	if err != nil || len(full) != 7 || full[0].GetSeq() != 1 || full[6].GetSeq() != 7 {
		t.Fatalf("ReadHistoryPage after auto-split = (%d, %v), want 7", len(full), err)
	}

	// 4. 单条事件超过 MaxArchiveSegmentBytes 必须 Fail-Closed 返回 ErrArchiveTooLarge。
	store.MaxArchiveSegmentBytes = 100
	if _, _, err := store.ArchiveSession(ctx, sidSplit, 7); !errors.Is(err, session.ErrArchiveTooLarge) {
		t.Fatalf("oversized single event archive = %v, want ErrArchiveTooLarge", err)
	}
}

type countingArchiveStore struct {
	storage.ArchiveStore
	getSegments int
	getManifest int
}

func (c *countingArchiveStore) GetSegments(ctx context.Context, sessionID string) ([]storage.ArchiveSegment, error) {
	c.getSegments++
	return c.ArchiveStore.GetSegments(ctx, sessionID)
}

func (c *countingArchiveStore) GetManifest(ctx context.Context, sessionID string) (storage.ArchiveManifest, bool, error) {
	c.getManifest++
	return c.ArchiveStore.GetManifest(ctx, sessionID)
}

func TestReadHistoryPageHotPathZeroArchiveQueries(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	arch := &countingArchiveStore{ArchiveStore: cores.Archives}
	blobs := artifact.NewMemBlobs()
	store := &session.Store{
		Log: cores.Log, SessionTx: cores.SessionTx, IDs: ids.Sequential("ev"), Clock: clk,
		Snapshots: cores.Snapshots, Deletions: cores.Deletions, Archives: arch, Blobs: blobs,
	}

	const sid = "ses-hot-zero-arch"
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1", Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "m1"}}}}}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1", Steered: true, Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "m2"}}}}}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1", Steered: true, Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "m3"}}}}}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1", Steered: true, Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "m4"}}}}}}},
	); err != nil {
		t.Fatal(err)
	}

	// 热会话读取：0 次归档查询（GetSegments=0, GetManifest=0）。
	if rows, err := store.ReadHistoryPage(ctx, sid, 0, 10); err != nil || len(rows) != 5 {
		t.Fatalf("hot ReadHistoryPage(0,10) = (%d, %v), want 5", len(rows), err)
	}
	if rows, err := store.ReadHistoryPage(ctx, sid, 2, 10); err != nil || len(rows) != 3 {
		t.Fatalf("hot ReadHistoryPage(2,10) = (%d, %v), want 3", len(rows), err)
	}
	if arch.getSegments != 0 || arch.getManifest != 0 {
		t.Fatalf("hot path queried archive: segments=%d manifest=%d, want 0/0", arch.getSegments, arch.getManifest)
	}

	// 归档裁剪前 3 条（保留锚点 3 及热尾 4,5）后：
	if _, ok, err := store.ArchiveSession(ctx, sid, 3); err != nil || !ok {
		t.Fatalf("ArchiveSession(3) = (%v, %v)", ok, err)
	}
	arch.getSegments, arch.getManifest = 0, 0

	// 读未裁剪热尾：仍为 0 次归档查询。
	if rows, err := store.ReadHistoryPage(ctx, sid, 3, 10); err != nil || len(rows) != 2 || rows[0].GetSeq() != 4 {
		t.Fatalf("hot tail ReadHistoryPage(3,10) = (%d, %v), want 2 starting at 4", len(rows), err)
	}
	if arch.getSegments != 0 || arch.getManifest != 0 {
		t.Fatalf("hot tail queried archive: segments=%d manifest=%d, want 0/0", arch.getSegments, arch.getManifest)
	}

	// 读已裁剪前缀：仅调用轻量 GetSegments，绝不调用重型 GetManifest。
	if rows, err := store.ReadHistoryPage(ctx, sid, 0, 10); err != nil || len(rows) != 5 || rows[0].GetSeq() != 1 || rows[4].GetSeq() != 5 {
		t.Fatalf("cold+hot ReadHistoryPage(0,10) = (%d, %v), want 5 (1..5)", len(rows), err)
	}
	if arch.getSegments != 1 || arch.getManifest != 0 {
		t.Fatalf("cold prefix archive calls: segments=%d manifest=%d, want 1/0", arch.getSegments, arch.getManifest)
	}
}

type hookPutSnapshots struct {
	session.Snapshots
	afterPut func(ctx context.Context)
}

func (s *hookPutSnapshots) Put(ctx context.Context, snap *v1.SessionSnapshot) error {
	if err := s.Snapshots.Put(ctx, snap); err != nil {
		return err
	}
	if fn := s.afterPut; fn != nil {
		s.afterPut = nil
		fn(ctx)
	}
	return nil
}

func TestEndUserTombstonePreventsColdHydrationSnapshotResurrection(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	blobs := artifact.NewMemBlobs()
	hookedSnaps := &hookPutSnapshots{Snapshots: cores.Snapshots}
	store := &session.Store{
		Log: cores.Log, SessionTx: cores.SessionTx, IDs: ids.Sequential("ev"), Clock: clk,
		Snapshots: hookedSnaps, Deletions: cores.Deletions, Archives: cores.Archives, Blobs: blobs,
		SnapshotEvery: 1,
	}

	const sid = "ses-eu-tombstone-cold"
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1", Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hello"}}}}}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1", Steered: true, Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "world"}}}}}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1", Steered: true, Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "tail"}}}}}}},
	); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := store.ArchiveSession(ctx, sid, 3); err != nil || !ok {
		t.Fatalf("ArchiveSession(3) = (%v, %v)", ok, err)
	}

	// 场景 1：归档后删除快照并标记 EndUser 墓碑，冷区水合必须在写回快照前被拦截并返回 ErrGone。
	if err := cores.Snapshots.Delete(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if _, err := cores.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		BusinessLine: "acme", EndUser: "alice", RequestID: "eu-erase-1", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := store.LoadLive(ctx, sid, cores.Deletions); !errors.Is(err, session.ErrGone) || got != nil {
		t.Fatalf("LoadLive after EndUser tombstone = (%v, %v), want (nil, ErrGone)", got != nil, err)
	}
	if cached, err := cores.Snapshots.Get(ctx, sid); err != nil || cached != nil {
		t.Fatalf("EndUser tombstone allowed snapshot resurrection: cached=%v err=%v", cached != nil, err)
	}

	// 场景 2：写入快照与 EndUser 墓碑并发交错（写后立即落盘墓碑），RecheckEndUser 必须删除刚写入的快照。
	cores2 := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	hookedSnaps2 := &hookPutSnapshots{Snapshots: cores2.Snapshots}
	store2 := &session.Store{
		Log: cores2.Log, SessionTx: cores2.SessionTx, IDs: ids.Sequential("ev2"), Clock: clk,
		Snapshots: hookedSnaps2, Deletions: cores2.Deletions, Archives: cores2.Archives, Blobs: artifact.NewMemBlobs(),
		SnapshotEvery: 1,
	}
	const sid2 = "ses-eu-tombstone-race"
	st2 := &session.State{SessionID: sid2}
	if err := store2.Commit(ctx, st2,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "bob", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1", Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}}}}}},
	); err != nil {
		t.Fatal(err)
	}
	if err := cores2.Snapshots.Delete(ctx, sid2); err != nil {
		t.Fatal(err)
	}
	hookedSnaps2.afterPut = func(c context.Context) {
		_, _ = cores2.Deletions.MarkEndUser(c, &lifecycle.EndUserTombstone{
			BusinessLine: "acme", EndUser: "bob", RequestID: "eu-erase-race", RequestedAt: clk.Now(),
		})
	}
	// Load 写回快照后触发 RecheckEndUser 删除刚写入的快照。
	if _, err := store2.Load(ctx, sid2); err != nil {
		t.Fatal(err)
	}
	if cached, err := cores2.Snapshots.Get(ctx, sid2); err != nil || cached != nil {
		t.Fatalf("concurrent EndUser tombstone left snapshot behind: cached=%v err=%v", cached != nil, err)
	}
}

type failNthPutBlobStore struct {
	*customErrBlobStore
	puts    int
	failNth int
	failErr error
}

func (b *failNthPutBlobStore) Put(ctx context.Context, key string, r io.Reader) error {
	b.puts++
	if b.puts == b.failNth {
		return b.failErr
	}
	return b.customErrBlobStore.Put(ctx, key, r)
}

func TestArchiveSessionPartialMultiSubsegmentFailureReportsCommittedProgress(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 8, 12, 12, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	putBoom := errors.New("blob store put failed on subsegment 2")
	blobs := &failNthPutBlobStore{
		customErrBlobStore: &customErrBlobStore{data: map[string][]byte{}},
		failNth:            2,
		failErr:            putBoom,
	}
	store := &session.Store{
		Log: cores.Log, SessionTx: cores.SessionTx, IDs: ids.Sequential("ev"), Clock: clk,
		Snapshots: cores.Snapshots, Deletions: cores.Deletions, Archives: cores.Archives, Blobs: blobs,
		MaxArchiveSegmentBytes: 1500,
	}

	const sid = "ses-partial-subseg"
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	bigText := string(bytes.Repeat([]byte("Z"), 600))
	for i := 1; i <= 6; i++ {
		if err := store.Commit(ctx, st, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec-1", Steered: i > 1,
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: bigText}}}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	manifest, archived, err := store.ArchiveSession(ctx, sid, 6)
	if !errors.Is(err, putBoom) {
		t.Fatalf("ArchiveSession err = %v, want %v", err, putBoom)
	}
	if !archived || manifest.ArchivedThroughSeq == 0 || manifest.ArchivedThroughSeq >= 6 {
		t.Fatalf("partial ArchiveSession = (archived=%v, thru=%d), want (true, 1..5)", archived, manifest.ArchivedThroughSeq)
	}
	if len(manifest.Segments) != 1 || manifest.Segments[0].ToSeq != manifest.ArchivedThroughSeq || manifest.Segments[0].SizeBytes <= 0 {
		t.Fatalf("partial manifest segments = %+v, want 1 committed segment ending at %d", manifest.Segments, manifest.ArchivedThroughSeq)
	}
}
