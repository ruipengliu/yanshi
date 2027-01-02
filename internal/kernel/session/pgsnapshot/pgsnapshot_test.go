package pgsnapshot_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshottest"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestGetInExecutionTransaction(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	s := pgsnapshot.Store{Pool: pool}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const id = "ses_v1_000_000_tx"
	if err := s.Put(ctx, &v1.SessionSnapshot{SessionId: id, Seq: 1}); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if err := pg.LockSession(ctx, pool, tx, id); err != nil {
		t.Fatal(err)
	}
	txCtx := pg.WithTx(ctx, pool, tx)
	if err := s.Put(txCtx, &v1.SessionSnapshot{SessionId: id, Seq: 2}); !errors.Is(err, txscope.ErrInTransaction) {
		t.Fatalf("Put inside execution tx = %v, want txscope.ErrInTransaction", err)
	}
	if err := s.Delete(txCtx, id); !errors.Is(err, txscope.ErrInTransaction) {
		t.Fatalf("Delete inside execution tx = %v, want txscope.ErrInTransaction", err)
	}
	if snap, err := s.Get(txCtx, id); err != nil || snap.GetSeq() != 1 {
		t.Fatalf("Get = %v, %v", snap, err)
	}
	// 外层事务仍持有执行锁，另一连接的删除应能完成，下一条语句应看到删除。
	if err := s.Delete(ctx, id); err != nil {
		t.Fatal(err)
	}
	if snap, err := s.Get(txCtx, id); err != nil || snap != nil {
		t.Fatalf("Get after Delete = %v, %v", snap, err)
	}
	// 仅本事务可见的损坏快照用于确认 Get 沿用了同一连接。
	if _, err := tx.Exec(ctx, `INSERT INTO session_snapshots(session_id, seq, data) VALUES ($1, 2, $2)`, id, []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(txCtx, id); !errors.Is(err, session.ErrSnapshotCorrupt) {
		t.Fatalf("corrupt snapshot = %v", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL search_path = pg_catalog`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(txCtx, id); err == nil || errors.Is(err, session.ErrSnapshotCorrupt) {
		t.Fatalf("expected SQL error, got %v", err)
	}
}

func TestStore(t *testing.T) {
	snapshottest.Run(t, func(t *testing.T) session.Snapshots {
		pool, _ := pgtest.Fresh(t)
		return pgsnapshot.Store{Pool: pool}
	})
}

func TestHeadRepair(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	log := pglog.New(pool, n)
	tx := storage.SessionTxFunc(func(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		commit, err := fn(ctx, nil)
		if err != nil || len(commit.Events) == 0 {
			return storage.SessionCommitResult{}, err
		}
		head, err := log.CommitBatch(ctx, scope, commit.ExpectedSeq, nil, commit.Wake, commit.Outbox, commit.Events...)
		return storage.SessionCommitResult{HeadSeq: head}, err
	})
	snapshottest.RunHeadRepair(t, log, tx, pgsnapshot.Store{Pool: pool}, func(t *testing.T, id string) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), `UPDATE session_snapshots SET data=$1 WHERE session_id=$2`, []byte{0xff}, id); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSnapshotDeletionBarrier(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	d := pglifecycle.Deletions{Pool: pool, Notifier: n}
	snapshottest.RunDeletionBarrier(t, pgsnapshot.Store{Pool: pool}, d, func(t *testing.T, id string) {
		t.Helper()
		var count int
		if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM session_snapshots WHERE session_id = $1`, id).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Errorf("session_snapshots after Complete: %d rows", count)
		}
	})
}

func TestStoredSnapshotValidatesRowIdentity(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	s := pgsnapshot.Store{Pool: pool}
	ctx := t.Context()
	id := "ses_v1_000_000_identity"
	snap := &v1.SessionSnapshot{Version: session.ProjectionVersion, SessionId: id, Seq: 17, Created: &v1.SessionCreated{BusinessLine: "biz", EndUser: "u"}}
	if err := s.Put(ctx, snap); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		"UPDATE session_snapshots SET seq=-1 WHERE session_id=$1",
		"UPDATE session_snapshots SET seq=0 WHERE session_id=$1",
		"UPDATE session_snapshots SET seq=18 WHERE session_id=$1",
		"UPDATE session_snapshots SET seq=17,session_id='ses_v1_000_000_other' WHERE session_id=$1",
	} {
		if _, err := pool.Exec(ctx, query, id); err != nil {
			t.Fatal(err)
		}
		var storedID string
		if err := pool.QueryRow(ctx, "SELECT session_id FROM session_snapshots").Scan(&storedID); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Get(ctx, storedID); got != nil || !errors.Is(err, session.ErrSnapshotCorrupt) {
			t.Error("snapshot row does not match its payload")
		}
	}
}

func TestRepetitiveSnapshotReducesTransfer(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	s := pgsnapshot.Store{Pool: pool}
	ctx := t.Context()
	id := "ses_v1_000_000_large"
	snap := &v1.SessionSnapshot{Version: session.ProjectionVersion, SessionId: id, Seq: 2000, Created: &v1.SessionCreated{BusinessLine: "biz", EndUser: "u"}}
	for i := range 1000 {
		snap.Executions = append(snap.Executions, &v1.ExecutionSnapshot{ExecId: fmt.Sprintf("exec_%d", i), BizVersion: "contract-version", ExecEpoch: 1, StartSeq: uint64(i + 1), Status: "done"})
	}
	if err := s.Put(ctx, snap); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, id)
	if err != nil || !proto.Equal(got, snap) {
		t.Fatal("snapshot round trip changed contents")
	}
	var transfer int
	if err := pool.QueryRow(ctx, "SELECT octet_length(data) FROM session_snapshots WHERE session_id=$1", id).Scan(&transfer); err != nil {
		t.Fatal(err)
	}
	if transfer >= proto.Size(snap)/2 {
		t.Errorf("repetitive snapshot wire bytes=%d raw=%d", transfer, proto.Size(snap))
	}
}

func TestSnapshotEndUserTombstoneBarrier(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	ctx := t.Context()
	s := pgsnapshot.Store{Pool: pool}
	d := pglifecycle.Deletions{Pool: pool, Notifier: n}
	if _, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		BusinessLine: "acme", EndUser: "alice", RequestID: "eu-del-1", RequestedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	const sid = "ses_v1_000_000_eu_tomb"
	snap := &v1.SessionSnapshot{
		Version:   session.ProjectionVersion,
		SessionId: sid,
		Seq:       5,
		Created:   &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"},
	}
	if err := s.Put(ctx, snap); err != nil {
		t.Fatalf("Put under EndUser tombstone returned unexpected err: %v", err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM session_snapshots WHERE session_id = $1`, sid).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("pgsnapshot.Put resurrected snapshot under active EndUser tombstone: rows=%d", count)
	}
}

func TestSnapshotEndUserTombstoneBlocksUntilPruned(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	ctx := t.Context()
	s := pgsnapshot.Store{Pool: pool}
	d := pglifecycle.Deletions{Pool: pool, Notifier: n}

	const sidExisting = "ses_v1_000_000_eu_expired_existing"
	const sidNew = "ses_v1_000_000_eu_expired_new"

	// 预先写入一条已有快照，模拟墓碑前存活会话。
	existingSnap := &v1.SessionSnapshot{
		Version:   session.ProjectionVersion,
		SessionId: sidExisting,
		Seq:       2,
		Created:   &v1.SessionCreated{BusinessLine: "acme", EndUser: "bob"},
	}
	if err := s.Put(ctx, existingSnap); err != nil {
		t.Fatal(err)
	}

	// 构造已完成且 expires_at 早于数据库当前时间、但尚未执行 PruneEndUsers 的用户级墓碑。
	past := time.Now().UTC().Add(-2 * time.Hour)
	b, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		BusinessLine: "acme", EndUser: "bob", RequestID: "eu-del-expired", RequestedAt: past.Add(-time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SealEndUser(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err := d.CompleteEndUser(ctx, b, past, past.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}

	// 未执行 PruneEndUsers 前，新快照插入必须被拒写（行不插入）。
	if err := s.Put(ctx, &v1.SessionSnapshot{
		Version:   session.ProjectionVersion,
		SessionId: sidNew,
		Seq:       3,
		Created:   &v1.SessionCreated{BusinessLine: "acme", EndUser: "bob"},
	}); err != nil {
		t.Fatalf("Put new snapshot under unpruned tombstone: %v", err)
	}
	var newCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM session_snapshots WHERE session_id = $1`, sidNew).Scan(&newCount); err != nil {
		t.Fatal(err)
	}
	if newCount != 0 {
		t.Fatalf("Put inserted snapshot before PruneEndUsers: rows=%d", newCount)
	}

	// 已有快照行同样不得被推进或更新。
	if err := s.Put(ctx, &v1.SessionSnapshot{
		Version:   session.ProjectionVersion,
		SessionId: sidExisting,
		Seq:       5,
		Created:   &v1.SessionCreated{BusinessLine: "acme", EndUser: "bob"},
	}); err != nil {
		t.Fatalf("Put update snapshot under unpruned tombstone: %v", err)
	}
	got, err := s.Get(ctx, sidExisting)
	if err != nil {
		t.Fatal(err)
	}
	if got.GetSeq() != 2 {
		t.Fatalf("Put updated snapshot seq from 2 to %d before PruneEndUsers", got.GetSeq())
	}
}
