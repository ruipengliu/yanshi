package pglog_test

import (
	"context"
	"errors"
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
