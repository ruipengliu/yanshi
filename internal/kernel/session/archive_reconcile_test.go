package session_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type lostReplyLedger struct {
	storage.ArchiveStore
	dropCommitReply bool
	failBeforeWrite bool
}

func (l *lostReplyLedger) CommitArchiveAndPrune(ctx context.Context, m storage.ArchiveManifest, snap *v1.SessionSnapshot) error {
	if l.failBeforeWrite {
		return context.DeadlineExceeded
	}
	if err := l.ArchiveStore.CommitArchiveAndPrune(ctx, m, snap); err != nil {
		return err
	}
	if l.dropCommitReply {
		return context.DeadlineExceeded
	}
	return nil
}

func (l *lostReplyLedger) CommitStagedArchiveAndPrune(ctx context.Context, m storage.ArchiveManifest, snap *v1.SessionSnapshot) error {
	if l.failBeforeWrite {
		return context.DeadlineExceeded
	}
	if err := l.ArchiveStore.CommitStagedArchiveAndPrune(ctx, m, snap); err != nil {
		return err
	}
	if l.dropCommitReply {
		return context.DeadlineExceeded
	}
	return nil
}

func seedEvents(t *testing.T, store *session.Store, sid string, count int) {
	t.Helper()
	ctx := t.Context()
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < count; i++ {
		if err := store.Commit(ctx, st, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec-1", Steered: i > 1,
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "msg"}}}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestArchiveObjectLedgerReconcilesCrashesSupersededAndLostReplies(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	dels, snaps, archives := cores.Deletions, cores.Snapshots, cores.Archives
	blobs := &customErrBlobStore{data: map[string][]byte{}}

	store := &session.Store{
		Log:             cores.Log,
		IDs:             ids.Sequential("ev"),
		Clock:           clk,
		Snapshots:       snaps,
		Deletions:       dels,
		Archives:        archives,
		Blobs:           blobs,
		ArchiveStageTTL: 10 * time.Minute,
	}

	// 1. 模拟上传中途崩溃：已登记 staging 且写入对象，但未调用 CommitArchiveAndPrune。
	sid := "ses-reconcile-1"
	seedEvents(t, store, sid, 5)
	crashedKey := session.ArchiveBlobKey(sid, 2)
	if err := archives.StageArchiveObject(ctx, sid, crashedKey, clk.Now(), clk.Now().Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, crashedKey, bytes.NewReader([]byte("orphan-cold-bytes"))); err != nil {
		t.Fatal(err)
	}
	// 租约未过期时，后台对账绝不误删在途上传对象。
	if n, err := store.ReconcileArchiveObjects(ctx, 10); err != nil || n != 0 {
		t.Fatalf("early reconcile = (%d, %v), want (0, nil)", n, err)
	}
	if _, ok := blobs.data[crashedKey]; !ok {
		t.Fatal("early reconcile deleted unexpired staging blob")
	}

	// 2. 正常封存至 seq=2，再升级封存至 seq=4 时故意让旧段即时删除失败 -> 旧段留在 obsolete 待对账。
	m1, ok, err := store.ArchiveSession(ctx, sid, 2)
	if err != nil || !ok {
		t.Fatalf("ArchiveSession(2) = (%+v, %v, %v)", m1, ok, err)
	}
	blobs.deleteErr = errors.New("transient s3 503")
	m2, ok, err := store.ArchiveSession(ctx, sid, 4)
	if err != nil || !ok {
		t.Fatalf("ArchiveSession(4) = (%+v, %v, %v)", m2, ok, err)
	}
	if _, exists := blobs.data[m1.BlobKey]; !exists {
		t.Fatal("expected superseded blob m1 to remain while blob store rejects deletes")
	}

	// 3. 恢复对象存储并推进时钟越过 crashedKey 租约 -> 一次对账同时回收崩溃孤儿与旧段，且绝不触碰活跃段 m2。
	blobs.deleteErr = nil
	clk.Advance(11 * time.Minute)
	reclaimed, err := store.ReconcileArchiveObjects(ctx, 10)
	if err != nil || reclaimed != 2 {
		t.Fatalf("ReconcileArchiveObjects = (%d, %v), want (2, nil)", reclaimed, err)
	}
	if _, exists := blobs.data[crashedKey]; exists {
		t.Fatal("crashed staging blob was not reclaimed")
	}
	if _, exists := blobs.data[m1.BlobKey]; exists {
		t.Fatal("superseded obsolete blob m1 was not reclaimed")
	}
	if _, exists := blobs.data[m2.BlobKey]; !exists {
		t.Fatal("active blob m2 was erroneously deleted")
	}
	stats, hasStats, err := store.ArchiveObjectStats(ctx)
	if err != nil || !hasStats || stats.Active != 1 || stats.Staging != 0 || stats.Obsolete != 0 {
		t.Fatalf("stats after reconcile = (%+v, %v, %v), want active=1 staging=0 obsolete=0", stats, hasStats, err)
	}

	// 4. 提交回包丢失（已提交 vs 已回滚）两种分支：
	// 4a. 已提交但丢回包 -> 账本已原子转为 active，推进时间后对账绝不误删。
	sidCommitted := "ses-lost-committed"
	wrapper := &lostReplyLedger{ArchiveStore: archives, dropCommitReply: true}
	storeLost := *store
	storeLost.Archives = wrapper
	seedEvents(t, &storeLost, sidCommitted, 3)
	if _, _, err := storeLost.ArchiveSession(ctx, sidCommitted, 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost committed reply err = %v, want DeadlineExceeded", err)
	}
	clk.Advance(15 * time.Minute)
	if n, err := storeLost.ReconcileArchiveObjects(ctx, 10); err != nil || n != 0 {
		t.Fatalf("reconcile after committed lost reply = (%d, %v), want (0, nil)", n, err)
	}
	if rows, err := storeLost.ReadHistoryPage(ctx, sidCommitted, 0, 10); err != nil || len(rows) != 3 {
		t.Fatalf("ReadHistoryPage after committed lost reply = (%d, %v), want 3", len(rows), err)
	}

	// 4b. 未提交（事务回滚）且丢回包 -> 账本停留在 staging，推进时间后由对账安全回收。
	sidRolledBack := "ses-lost-rolledback"
	wrapper.dropCommitReply = false
	wrapper.failBeforeWrite = true
	seedEvents(t, &storeLost, sidRolledBack, 3)
	beforeBlobs := len(blobs.data)
	if _, _, err := storeLost.ArchiveSession(ctx, sidRolledBack, 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost rolled-back reply err = %v, want DeadlineExceeded", err)
	}
	if len(blobs.data) != beforeBlobs+1 {
		t.Fatalf("expected uncommitted blob to remain pending reconcile, blobs=%d want %d", len(blobs.data), beforeBlobs+1)
	}
	clk.Advance(15 * time.Minute)
	if n, err := storeLost.ReconcileArchiveObjects(ctx, 10); err != nil || n != 1 {
		t.Fatalf("reconcile after rolled-back lost reply = (%d, %v), want (1, nil)", n, err)
	}
	if len(blobs.data) != beforeBlobs {
		t.Fatalf("rolled-back orphan blob leaked: blobs=%d want %d", len(blobs.data), beforeBlobs)
	}
}

func TestPurgeArchiveFencesConcurrentStagingAndSweepsLateUpload(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 7, 2, 10, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	dels, snaps, archives := cores.Deletions, cores.Snapshots, cores.Archives
	blobs := &customErrBlobStore{data: map[string][]byte{}}

	store := &session.Store{
		Log:             cores.Log,
		IDs:             ids.Sequential("ev"),
		Clock:           clk,
		Snapshots:       snaps,
		Deletions:       dels,
		Archives:        archives,
		Blobs:           blobs,
		ArchiveStageTTL: 10 * time.Minute,
	}

	sid := "ses-race-purge"
	seedEvents(t, store, sid, 4)
	m1, ok, err := store.ArchiveSession(ctx, sid, 2)
	if err != nil || !ok {
		t.Fatalf("ArchiveSession(2) = (%+v, %v, %v)", m1, ok, err)
	}

	// 并发归档器在墓碑写入前登记了 stagingKey，但 Blobs.Put 延迟到 PurgeArchive 之后才落盘。
	lateKey := session.ArchiveBlobKey(sid, 4)
	if err := archives.StageArchiveObject(ctx, sid, lateKey, clk.Now(), clk.Now().Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := dels.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "acme", Reason: "user_request", RequestedAt: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := store.PurgeArchive(ctx, sid); err != nil {
		t.Fatalf("PurgeArchive: %v", err)
	}
	// m1 立即被物理删除；lateKey 保留围栏行等待租约到期二次清扫。
	if _, exists := blobs.data[m1.BlobKey]; exists {
		t.Fatal("active blob m1 survived PurgeArchive")
	}
	if has, err := archives.HasSession(ctx, sid); err != nil || !has {
		t.Fatalf("expected fenced in-flight staging row to remain until lease expiry, has=%v err=%v", has, err)
	}

	// 延迟的 Blobs.Put 在 PurgeArchive 之后落盘；租约到期后后台对账自动二次清除并摘除账本行。
	if err := blobs.Put(ctx, lateKey, bytes.NewReader([]byte("late-put-bytes"))); err != nil {
		t.Fatal(err)
	}
	clk.Advance(11 * time.Minute)
	if n, err := store.ReconcileArchiveObjects(ctx, 10); err != nil || n != 1 {
		t.Fatalf("post-lease ReconcileArchiveObjects = (%d, %v), want (1, nil)", n, err)
	}
	if _, exists := blobs.data[lateKey]; exists {
		t.Fatal("late-uploaded blob survived post-lease reconciliation")
	}
	if has, err := archives.HasSession(ctx, sid); err != nil || has {
		t.Fatalf("HasSession after post-lease reconciliation = (%v, %v), want (false, nil)", has, err)
	}
}
