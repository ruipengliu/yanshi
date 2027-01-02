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
	hot, err := log.Read(ctx, sid, 0, 100)
	if err != nil {
		t.Fatalf("hot Read: %v", err)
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
	store := session.Store{Log: log, Archives: lostArchiveReply{archives}, Blobs: blobs, Clock: clock.Real{}, IDs: ids.Sequential("ev")}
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
		Log: cores.Log, IDs: ids.Sequential("ev"), Clock: clk,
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
