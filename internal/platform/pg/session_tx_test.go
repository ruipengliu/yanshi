package pg_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestBeginSessionTxRejectsInvalidOrNestedContext(t *testing.T) {
	ctx := t.Context()
	if _, _, err := pg.BeginLockedSessionTx(ctx, nil, ""); !errors.Is(err, storage.ErrInvalid) {
		t.Fatalf("BeginLockedSessionTx(empty sid) = %v, want ErrInvalid", err)
	}
	if err := pg.BeginSessionTx(ctx, nil, "", func(context.Context, pgx.Tx) error { return nil }); !errors.Is(err, storage.ErrInvalid) {
		t.Fatalf("BeginSessionTx(empty sid) = %v, want ErrInvalid", err)
	}
	nested, err := storage.EnterSessionTxContext(ctx, "ses_outer")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := pg.BeginLockedSessionTx(nested, nil, "ses_inner"); err == nil {
		t.Fatal("BeginLockedSessionTx(nested) succeeded, want error")
	}
	if err := pg.BeginSessionTx(nested, nil, "ses_inner", func(context.Context, pgx.Tx) error { return nil }); err == nil {
		t.Fatal("BeginSessionTx(nested) succeeded, want error")
	}
}

func TestSessionDeletedFailClosedOnUnresolvableOwner(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	noopDecode := func([]byte, string, uint64) (string, string) { return "", "" }

	// 真正空会话（无 sessions 行且无任何底层数据）返回 (false, nil)。
	if del, err := pg.SessionDeleted(ctx, pool, "ses_empty", noopDecode); err != nil || del {
		t.Fatalf("SessionDeleted(empty) = (%v, %v), want (false, nil)", del, err)
	}

	// 无 sessions 行但存在损坏快照：无法解析所有者，必须 Fail-Closed 返回错误。
	if _, err := pool.Exec(ctx, `INSERT INTO session_snapshots (session_id, seq, data) VALUES ($1, 1, $2)`, "ses_bad_snap", []byte("corrupt")); err != nil {
		t.Fatal(err)
	}
	if del, err := pg.SessionDeleted(ctx, pool, "ses_bad_snap", noopDecode); err == nil || del {
		t.Fatalf("SessionDeleted(corrupt snapshot) = (%v, %v), want error", del, err)
	}

	// 无 sessions 行但 seq=1 事件 schema_version 异常：无法解析所有者，必须 Fail-Closed 返回错误。
	if _, err := pool.Exec(ctx, `INSERT INTO events (session_id, seq, data, schema_version) VALUES ($1, 1, $2, 99)`, "ses_bad_schema", []byte("opaque")); err != nil {
		t.Fatal(err)
	}
	if del, err := pg.SessionDeleted(ctx, pool, "ses_bad_schema", noopDecode); err == nil || del {
		t.Fatalf("SessionDeleted(bad schema_version) = (%v, %v), want error", del, err)
	}
}

func TestBeginSessionTxSharesSessionLock(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	const sid = "会话'\\多字节"
	check := func(id string) error {
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '150ms'"); err != nil {
				return err
			}
			return pg.LockSession(ctx, pool, tx, id)
		})
	}
	var committed bool
	err := pg.BeginSessionTx(ctx, pool, sid, func(txCtx context.Context, tx pgx.Tx) error {
		var isolation string
		if err := tx.QueryRow(txCtx, "SHOW transaction_isolation").Scan(&isolation); err != nil {
			return err
		}
		if isolation != "read committed" {
			t.Fatalf("isolation=%s", isolation)
		}
		if err := check(sid + "2"); err != nil {
			return err
		}
		var pgErr *pgconn.PgError
		if err := check(sid); !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
			t.Fatalf("same session must wait for the lock, got %v", err)
		}
		if !pg.OnSessionTxCommit(txCtx, pool, func() { committed = true }) || committed {
			t.Fatal("invalid commit callback ordering")
		}
		return nil
	})
	if err != nil || !committed {
		t.Fatalf("committed=%t err=%v", committed, err)
	}
	if err := check(sid); err != nil {
		t.Fatalf("session lock survived commit: %v", err)
	}
}
