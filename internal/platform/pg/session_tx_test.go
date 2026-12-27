package pg_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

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
