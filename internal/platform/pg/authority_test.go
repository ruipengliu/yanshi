package pg_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func scanUserValue[T any](row pgx.Row) (T, error) {
	var v T
	err := row.Scan(&v)
	return v, err
}

// 只等当前连接实际阻塞的查询，不靠定时器猜测交错顺序。
func waitForUserRead[T any](ctx context.Context, t *testing.T, tx pgx.Tx, done <-chan T) {
	t.Helper()
	for {
		var waiting bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted
            AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
		select {
		case got := <-done:
			t.Fatalf("read completed before the blocker released: %+v", got)
		default:
		}
	}
}

func TestUserReadTransactionScope(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	// 行锁会分配事务号并写 WAL。独立查询不应把每次未命中都变成同步写。
	assigned := func(ctx context.Context) bool {
		t.Helper()
		xid, err := pg.UserRow(ctx, pool, "reader", scanUserValue[bool], "SELECT pg_current_xact_id_if_assigned() IS NOT NULL")
		if err != nil {
			t.Fatal(err)
		}
		return xid
	}
	if assigned(ctx) {
		t.Error("standalone read assigned a transaction ID")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	txCtx := pg.WithTx(ctx, pool, tx)
	// 已有事务复用共享槽位咨询锁（与写触发器一致），既阻断并发迁槽也不分配额外事务号或 MultiXact。
	if assigned(txCtx) {
		t.Error("joined read unnecessarily assigned a transaction ID")
	}
	locked, err := pg.UserRow(txCtx, pool, "reader", scanUserValue[bool], `SELECT EXISTS (
		SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory'
		AND granted AND mode='ShareLock' AND objsubid=2
		AND classid::bigint=(2 << 16)+$1::int AND objid='slot_fences'::regclass::oid)`, shard.Hash("reader"))
	if err != nil || !locked {
		t.Fatalf("joined read lost the shared slot lock: locked=%t err=%v", locked, err)
	}
}

// 等真实阻塞关系出现后再放行。第二条查询与第一条归属核验都不能使用等待前的快照。
func TestUserReadAfterOwnershipChange(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const user = "reader"
	slot := shard.Hash(user)
	// 测试夹具会回收 schema，恢复被删除的槽位。
	defer func() {
		if _, err := pool.Exec(t.Context(), "INSERT INTO slot_fences (slot,state,target_shard) VALUES ($1,'',0) ON CONFLICT DO NOTHING", slot); err != nil {
			t.Error(err)
		}
	}()
	for _, tc := range []struct {
		change, want string
		wantErr      error
	}{
		{"UPDATE slot_fences SET state='draining' WHERE slot=$1", "draining", nil},
		{"UPDATE slot_fences SET state='fenced' WHERE slot=$1", "", shard.ErrSlotFenced},
		{"UPDATE slot_fences SET state='' WHERE slot=$1", "", nil},
		{"DELETE FROM slot_fences WHERE slot=$1", "", shard.ErrSlotFenced},
	} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, tc.change, slot); err != nil {
			t.Fatal(err)
		}
		type result struct {
			state string
			err   error
		}
		done := make(chan result, 1)
		go func() {
			state, err := pg.UserRow(ctx, pool, user, scanUserValue[string], "SELECT state FROM slot_fences WHERE slot=$1", slot)
			done <- result{state, err}
		}()
		waitForUserRead(ctx, t, tx, done)
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		got := <-done
		if got.state != tc.want || !errors.Is(got.err, tc.wantErr) {
			t.Fatalf("after %s: %+v", tc.change, got)
		}
	}
}

func TestUserReadProtectsOnlyItsOwnSlot(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const user = "reader"
	slot := shard.Hash(user)
	blocker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	// 在第二条语句暂停，验证归属锁仍覆盖查询。单个 bigint 的测试锁与业务锁分开。
	if _, err := blocker.Exec(ctx, "SELECT pg_advisory_xact_lock(pg_backend_pid()::bigint)"); err != nil {
		t.Fatal(err)
	}
	pid := int64(blocker.Conn().PgConn().PID())
	done := make(chan error, 1)
	go func() {
		_, err := pg.UserRow(ctx, pool, user, scanUserValue[int32], "SELECT 1 FROM pg_advisory_xact_lock($1::bigint)", pid)
		done <- err
	}()
	waitForUserRead(ctx, t, blocker, done)
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '250ms'"); err != nil {
			return err
		}
		const seal = "UPDATE slot_fences SET state='fenced' WHERE slot=$1"
		if _, err := tx.Exec(ctx, seal, slot^1); err != nil {
			t.Fatalf("unrelated slot: %v", err)
		}
		_, err := tx.Exec(ctx, seal, slot)
		return err
	})
	var dbErr *pgconn.PgError
	if !errors.As(err, &dbErr) || dbErr.Code != "55P03" {
		t.Fatalf("writer was not blocked by the read: %v", err)
	}
	if err := blocker.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestUserReadRejectsStaleSnapshots(t *testing.T) {
	ctx := t.Context()
	base, _ := pgtest.Fresh(t)
	for setting, value := range map[string]string{
		"default_transaction_isolation": "repeatable read",
		"default_transaction_read_only": "on",
	} {
		cfg := base.Config()
		cfg.ConnConfig.RuntimeParams[setting] = value
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.Ping(ctx); err != nil {
			pool.Close()
			t.Fatal(err)
		}
		got, err := pg.UserRow(ctx, pool, "reader", scanUserValue[bool], "SELECT true")
		pool.Close()
		if err == nil || got {
			t.Errorf("%s accepted an unverified result", setting)
		}
	}
}

func TestUserReadRejectsDisabledGuard(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	if _, err := pool.Exec(ctx, "ALTER TABLE slot_fences DISABLE TRIGGER slot_change"); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := pool.Exec(ctx, "ALTER TABLE slot_fences ENABLE ALWAYS TRIGGER slot_change"); err != nil {
			t.Error(err)
		}
	}()
	if value, err := pg.UserRow(ctx, pool, "reader", scanUserValue[bool], "SELECT true"); err == nil || value {
		t.Fatalf("disabled guard returned %t, err=%v", value, err)
	}
}

func TestUserReadLockNamespace(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	const user = "reader"
	// 队列按业务线和用户使用两段 int16 优先级，槽位不能和这些键或单 bigint 锁相撞。
	isolated, err := pg.UserRow(ctx, pool, user, scanUserValue[bool], `SELECT EXISTS (
        SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory'
        AND granted AND mode='ShareLock' AND objsubid=2
        AND classid::bigint=(2 << 16)+$1::int AND objid='slot_fences'::regclass::oid)`, shard.Hash(user))
	if err != nil || !isolated {
		t.Fatalf("separate slot lock namespace=%t err=%v", isolated, err)
	}
}
