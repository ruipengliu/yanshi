package pglog_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

const markSQL = `INSERT INTO session_tombstones (session_id,business_line,reason,requested_at) VALUES ($1,'biz','erase',now())`
const deletingSession = "ses_v1_000_000_deleted"

// 直接写入墓碑，确保另一进程和其他数据库客户端也遵守同一写入顺序。
func TestDeletionWaitsForSessionCommit(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	ctx := t.Context()
	log := pglog.New(pool, n)
	mark := func(sid string) error {
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='150ms'`); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, markSQL, sid)
			return err
		})
	}
	for _, path := range []string{"execution", "log"} {
		t.Run(path, func(t *testing.T) {
			sid := deletingSession + path
			blocked := func(ctx context.Context, tx pgx.Tx) error {
				if _, err := log.CommitBatch(pg.WithTx(ctx, pool, tx), lifecycle.SessionOnly(sid), 0, nil, nil, nil, &v1.Event{Id: "event"}); err != nil {
					return err
				}
				if err := mark(sid + "2"); err != nil {
					return err
				}
				var pgErr *pgconn.PgError
				if err := mark(sid); !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
					t.Fatalf("concurrent deletion was not blocked: %v", err)
				}
				return nil
			}
			var err error
			if path == "execution" {
				err = pg.BeginSessionTx(ctx, pool, sid, blocked)
			} else {
				err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return blocked(ctx, tx) })
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := mark(sid); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAppendRechecksAfterWaitingForDeletion(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	log := pglog.New(pool, n)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mark, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer mark.Rollback(context.Background())
	if _, err := mark.Exec(ctx, markSQL, deletingSession); err != nil {
		t.Fatal(err)
	}
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pid := writer.Conn().PgConn().PID()
	done := make(chan error, 1)
	go func() {
		_, err := log.CommitBatch(pg.WithTx(ctx, pool, writer), lifecycle.SessionOnly(deletingSession), 0, nil, nil, nil, &v1.Event{Id: "late"})
		if err == nil {
			err = writer.Commit(ctx)
		} else {
			_ = writer.Rollback(context.Background())
		}
		done <- err
	}()
	// 等待真实锁依赖，避免用固定时长推测并发顺序。
	var waiting bool
	for !waiting {
		select {
		case err := <-done:
			t.Fatalf("append returned before deletion resolved: %v", err)
		default:
		}
		if err := mark.QueryRow(ctx, `SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))`, pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := mark.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, session.ErrGone) {
		t.Fatalf("late append = %v, want gone", err)
	}
	if _, err := log.CommitBatch(ctx, lifecycle.SessionOnly(deletingSession), 0, nil, nil, nil, &v1.Event{Id: "late"}); !errors.Is(err, session.ErrGone) {
		t.Fatalf("standalone append = %v, want gone", err)
	}
	if events, err := log.Read(ctx, deletingSession, 0, 0); err != nil || len(events) != 0 {
		t.Fatalf("left %d events, err %v", len(events), err)
	}
}

// 首次核验通过后追加仍可能等待会话锁。锁释放时必须看到已生效的用户屏障。
func TestLiveAppendRechecksOwnerAfterLockWait(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	log := pglog.New(pool, n)
	d := pglifecycle.Deletions{Pool: pool, Notifier: n}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	blocker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(context.Background())
	scope := lifecycle.Scope{SessionID: deletingSession, BusinessLine: "biz", EndUser: "u"}
	if err := pg.LockSession(ctx, pool, blocker, scope.SessionID); err != nil {
		t.Fatal(err)
	}
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pid := writer.Conn().PgConn().PID()
	done := make(chan error, 1)
	go func() {
		_, err := log.CommitBatch(pg.WithTx(ctx, pool, writer), scope, 0, nil, nil, nil, &v1.Event{Id: "late"})
		if err == nil {
			err = writer.Commit(ctx)
		} else {
			_ = writer.Rollback(context.Background())
		}
		done <- err
	}()
	var waiting bool
	for !waiting {
		select {
		case err := <-done:
			t.Fatalf("append skipped session lock: %v", err)
		default:
		}
		if err := blocker.QueryRow(ctx, `SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))`, pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: scope.BusinessLine, EndUser: scope.EndUser, RequestID: "erase", RequestedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := blocker.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, eventlog.ErrGone) {
		t.Fatalf("late append: %v", err)
	}
	if _, err := log.CommitBatch(ctx, scope, 0, nil, nil, nil, &v1.Event{Id: "retry"}); !errors.Is(err, eventlog.ErrGone) {
		t.Fatalf("standalone retry: %v", err)
	}
	if events, err := log.Read(ctx, scope.SessionID, 0, 0); err != nil || len(events) != 0 {
		t.Fatalf("events=%d err=%v", len(events), err)
	}
}
