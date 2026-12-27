package pg

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// 权威查询必须先确认本库归属。即使查不到撤回记录或删除屏障，也不能跳过检查。
// 独立查询只做只读操作。已加入事务时后续还可能写入，必须遵循写者的行锁顺序。
// pgx 批处理把两个语句放在同一事务、一次往返内，第二条语句的快照在加锁之后取得。
func readUser[T any](ctx context.Context, pool *pgxpool.Pool, user string, decode func(pgx.Rows) (T, error), query string, args ...any) (T, error) {
	var zero, out T
	tx, joined, err := Tx(ctx, pool)
	if err != nil {
		return zero, err
	}
	send := pool.SendBatch
	if joined {
		send = tx.SendBatch
	}
	var batch pgx.Batch
	batch.Queue("SELECT yanshi_guard_user_read($1, $2)", shard.Hash(user), joined)
	batch.Queue(query, args...).Query(func(rows pgx.Rows) error {
		var err error
		out, err = decode(rows)
		return err
	})
	if err := send(ctx, &batch).Close(); err != nil {
		return zero, SlotError(err)
	}
	return out, nil
}

// UserRow 在用户归属锁内解码单行，空结果保留 pgx.ErrNoRows。
func UserRow[T any](ctx context.Context, pool *pgxpool.Pool, user string, decode func(pgx.Row) (T, error), query string, args ...any) (T, error) {
	return readUser(ctx, pool, user, func(rows pgx.Rows) (T, error) {
		return pgx.CollectExactlyOneRow(rows, func(row pgx.CollectableRow) (T, error) { return decode(row) })
	}, query, args...)
}

// UserRows 在用户归属锁内解码一组记录。
func UserRows[T any](ctx context.Context, pool *pgxpool.Pool, user string, decode func(pgx.Row) (T, error), query string, args ...any) ([]T, error) {
	return readUser(ctx, pool, user, func(rows pgx.Rows) ([]T, error) {
		return pgx.CollectRows(rows, func(row pgx.CollectableRow) (T, error) { return decode(row) })
	}, query, args...)
}
