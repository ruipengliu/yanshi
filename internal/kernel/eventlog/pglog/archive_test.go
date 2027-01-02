package pglog_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func waitArchiveSafe(t *testing.T, log *pglog.Log, sid string, want uint64) {
	t.Helper()
	ctx := t.Context()
	deadline := time.Now().Add(5 * time.Second)
	for {
		m, _, err := log.GetManifest(ctx, sid)
		if err != nil {
			t.Fatalf("GetManifest: %v", err)
		}
		if m.SafeThroughSeq >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("SafeThroughSeq = %d, want >= %d", m.SafeThroughSeq, want)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestPGSealedArchiveAndPrune(t *testing.T) {
	pool, notifier := pgtest.Fresh(t)
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	log := pglog.New(pool, notifier)
	snaps := pgsnapshot.Store{Pool: pool}
	dels := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
	blobs := artifact.NewMemBlobs()

	store := &session.Store{
		Log:       log,
		SessionTx: batchSessionTx(log, nil),
		IDs:       ids.Sequential("ev"),
		Clock:     clk,
		Snapshots: snaps,
		Deletions: dels,
		Archives:  log,
		Blobs:     blobs,
	}

	sid := "pg-arch-1"
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme",
			EndUser:      "alice",
			Target:       &v1.TargetRef{TargetId: "t1", Version: "1"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: "exec-1",
			Input:  []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hello"}}}},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if err := store.Commit(ctx, st, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId:  "exec-1",
				Steered: true,
				Input:   []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "follow-up"}}}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 等待集群级 xmin 越过本会话前 6 条事件，避免并行测试包的短事务干扰锁等待断言。
	waitArchiveSafe(t, log, sid, 6)

	// 主写入持锁时，归档事务必须等候同一把锁。
	_, tx, err := pg.BeginLockedSessionTx(ctx, pool, sid)
	if err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	_, _, blocked := store.ArchiveSession(wait, sid, 4)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(blocked, context.DeadlineExceeded) {
		t.Fatalf("archive ignored write lock: %v", blocked)
	}
	manifest, ok, err := store.ArchiveSession(ctx, sid, 4)
	if err != nil || !ok || manifest.ArchivedThroughSeq != 4 {
		t.Fatalf("ArchiveSession = (%+v, %v, %v)", manifest, ok, err)
	}

	// 热表 events 仅保留 seq=4(锚点),5,6。
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE session_id = $1`, sid).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("hot events row count = %d, want 3 (anchor 4 + tail 5,6)", count)
	}

	// LoadProjection 零冷读恢复并继续追加 seq=7。
	loaded, err := store.Load(ctx, sid)
	if err != nil || loaded.Seq != 6 {
		t.Fatalf("Load after PG archive = (seq=%d, err=%v)", loaded.Seq, err)
	}
	if err := store.Commit(ctx, loaded, &v1.Event{
		Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId:  "exec-1",
			Steered: true,
			Input:   []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "after-pg-archive"}}}},
		}},
	}); err != nil || loaded.Seq != 7 {
		t.Fatalf("append after PG archive: seq=%d err=%v", loaded.Seq, err)
	}

	// ReadHistoryPage 透明拼接冷热日志 [1..7]。
	full, err := store.ReadHistoryPage(ctx, sid, 0, 100)
	if err != nil || len(full) != 7 || full[0].GetSeq() != 1 || full[6].GetSeq() != 7 {
		t.Fatalf("PG ReadHistoryPage = len %d err=%v", len(full), err)
	}

	if _, err := pool.Exec(ctx, `UPDATE session_snapshots SET data='invalid' WHERE session_id=$1`, sid); err != nil {
		t.Fatal(err)
	}
	if restored, err := store.Load(ctx, sid); err != nil || restored.Seq != 7 {
		t.Fatalf("invalid snapshot recovery: %v", err)
	}
	// 墓碑存在时 CommitArchiveAndPrune 必须 Fail-Closed 返回 storage.ErrGone。
	if _, err := dels.Mark(ctx, &lifecycle.Tombstone{
		SessionID: sid, BusinessLine: "acme", Reason: "end_user", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ArchiveSession(ctx, sid, 7); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("PG archive after tombstone = %v, want storage.ErrGone", err)
	}

	// PurgeArchive 清理冷对象与 session_archives 记录。
	if err := store.PurgeArchive(ctx, sid); err != nil {
		t.Fatalf("PurgeArchive: %v", err)
	}
	if has, err := log.HasSession(ctx, sid); err != nil || has {
		t.Fatalf("HasSession after purge = (%v, %v), want (false, nil)", has, err)
	}
}

func TestPGArchiveObjectLedgerReconciliation(t *testing.T) {
	pool, notifier := pgtest.Fresh(t)
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC))
	log := pglog.New(pool, notifier)
	snaps := pgsnapshot.Store{Pool: pool}
	dels := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
	blobs := artifact.NewMemBlobs()

	store := &session.Store{
		Log:             log,
		SessionTx:       batchSessionTx(log, nil),
		IDs:             ids.Sequential("ev"),
		Clock:           clk,
		Snapshots:       snaps,
		Deletions:       dels,
		Archives:        log,
		Blobs:           blobs,
		ArchiveStageTTL: 5 * time.Minute,
	}

	sid := "pg-arch-ledger-1"
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if err := store.Commit(ctx, st, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec-1", Steered: st.Seq > 1,
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "msg"}}}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. 写入崩溃遗留的 staging 记录与对象，验证到期前不回收、到期后原子围栏并物理删除。
	orphanKey := session.ArchiveBlobKey(sid, 2)
	if err := log.StageArchiveObject(ctx, sid, orphanKey, clk.Now(), clk.Now().Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, orphanKey, strings.NewReader("orphan-pg-segment")); err != nil {
		t.Fatal(err)
	}
	waitArchiveSafe(t, log, sid, 5)
	m1, ok, err := store.ArchiveSession(ctx, sid, 3)
	if err != nil || !ok {
		t.Fatalf("ArchiveSession(3) = (%+v, %v, %v)", m1, ok, err)
	}
	if n, err := store.ReconcileArchiveObjects(ctx, 10); err != nil || n != 0 {
		t.Fatalf("premature PG reconcile = (%d, %v), want (0, nil)", n, err)
	}
	clk.Advance(6 * time.Minute)
	if n, err := store.ReconcileArchiveObjects(ctx, 10); err != nil || n != 1 {
		t.Fatalf("PG reconcile after expiry = (%d, %v), want (1, nil)", n, err)
	}
	if _, err := blobs.Get(ctx, orphanKey); err == nil {
		t.Fatal("orphan PG blob still readable after reconcile")
	}
	// 活跃冷段仍完好可读。
	full, err := store.ReadHistoryPage(ctx, sid, 0, 100)
	if err != nil || len(full) != 5 {
		t.Fatalf("ReadHistoryPage after PG reconcile = (%d, %v), want 5", len(full), err)
	}
	// 统计结果仅剩 1 条 active。
	stats, hasStats, err := store.ArchiveObjectStats(ctx)
	if err != nil || !hasStats || stats.Active != 1 || stats.Staging != 0 || stats.Obsolete != 0 {
		t.Fatalf("PG ArchiveObjectStats = (%+v, %v, %v), want active=1", stats, hasStats, err)
	}
	// 2. 墓碑生效后 StageArchiveObject 必须 Fail-Closed 返回 storage.ErrGone。
	if _, err := dels.Mark(ctx, &lifecycle.Tombstone{
		SessionID: sid, BusinessLine: "acme", Reason: "user_request", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := log.StageArchiveObject(ctx, sid, session.ArchiveBlobKey(sid, 5), clk.Now(), clk.Now().Add(5*time.Minute)); !errors.Is(err, storage.ErrGone) {
		t.Fatalf("StageArchiveObject after tombstone = %v, want storage.ErrGone", err)
	}
	if err := store.PurgeArchive(ctx, sid); err != nil {
		t.Fatalf("PurgeArchive: %v", err)
	}
	if has, err := log.HasSession(ctx, sid); err != nil || has {
		t.Fatalf("HasSession after PG purge = (%v, %v), want (false, nil)", has, err)
	}
}

func TestPGArchiveMultiSegmentAndOutboxWatermark(t *testing.T) {
	pool, notifier := pgtest.Fresh(t)
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC))
	log := pglog.New(pool, notifier)
	snaps := pgsnapshot.Store{Pool: pool}
	dels := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
	blobs := artifact.NewMemBlobs()

	store := &session.Store{
		Log: log, SessionTx: batchSessionTx(log, nil), IDs: ids.Sequential("ev"), Clock: clk,
		Snapshots: snaps, Deletions: dels, Archives: log, Blobs: blobs,
	}

	sid := "pg-arch-watermark-1"
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := store.Commit(ctx, st, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec-1", Steered: st.Seq > 1,
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "safe-part"}}}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	waitArchiveSafe(t, log, sid, 4)

	// 打开旁路未提交写事务压住集群级 xmin，再提交 seq=5..6。
	sideTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sideTx.Rollback(ctx) }()
	var sideXID string
	if err := sideTx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&sideXID); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.Commit(ctx, st, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec-1", Steered: true,
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "unsafe-part"}}}},
			}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	m0, has0, err := log.GetManifest(ctx, sid)
	if err != nil || has0 || m0.SafeThroughSeq != 4 {
		t.Fatalf("GetManifest under side tx = (%+v, %v, %v), want SafeThroughSeq=4", m0, has0, err)
	}
	// 超出安全水位的归档必须 Fail-Closed 返回 storage.ErrNotReady。
	if _, _, err := store.ArchiveSession(ctx, sid, 6); !errors.Is(err, storage.ErrNotReady) {
		t.Fatalf("ArchiveSession(6) under side tx = %v, want storage.ErrNotReady", err)
	}
	// 安全水位以内的增量归档 [1..4] 正常提交。
	m1, ok, err := store.ArchiveSession(ctx, sid, 4)
	if err != nil || !ok || len(m1.Segments) != 1 || m1.Segments[0].FromSeq != 1 || m1.Segments[0].ToSeq != 4 {
		t.Fatalf("ArchiveSession(4) = (%+v, %v, %v)", m1, ok, err)
	}
	// 释放旁路事务后水位推进至 6，增量归档第二段 [5..6]，首段保持 active 且不重写。
	if err := sideTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	waitArchiveSafe(t, log, sid, 6)
	m2, ok, err := store.ArchiveSession(ctx, sid, 6)
	if err != nil || !ok || len(m2.Segments) != 2 ||
		m2.Segments[0].BlobKey != m1.Segments[0].BlobKey ||
		m2.Segments[1].FromSeq != 5 || m2.Segments[1].ToSeq != 6 {
		t.Fatalf("ArchiveSession(6) = (%+v, %v, %v)", m2, ok, err)
	}
	stats, _, err := store.ArchiveObjectStats(ctx)
	if err != nil || stats.Active != 2 || stats.Obsolete != 0 {
		t.Fatalf("ArchiveObjectStats = (%+v, %v), want active=2 obsolete=0", stats, err)
	}
	full, err := store.ReadHistoryPage(ctx, sid, 0, 100)
	if err != nil || len(full) != 6 || full[0].GetSeq() != 1 || full[5].GetSeq() != 6 {
		t.Fatalf("ReadHistoryPage multi-segment = (%d, %v)", len(full), err)
	}
}
