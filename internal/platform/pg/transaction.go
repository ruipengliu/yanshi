package pg

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/txscope"
)

type transactionKey struct{}

type transactionScope struct {
	pool  *pgxpool.Pool
	tx    pgx.Tx
	state *SessionTxState
}

// WithTx 让同一存储系统的操作沿用当前事务。调用方须保证事务内只有一个分片键。
// 若 ctx 已绑定同一连接池与同一事务，保留既有 SessionTxState，避免嵌套调用丢弃锁与隔离级别缓存。
func WithTx(ctx context.Context, pool *pgxpool.Pool, tx pgx.Tx) context.Context {
	if prev, ok := ctx.Value(transactionKey{}).(transactionScope); ok && prev.pool == pool && prev.tx == tx {
		return ctx
	}
	return context.WithValue(txscope.Bind(ctx, ""), transactionKey{}, transactionScope{pool: pool, tx: tx, state: &SessionTxState{}})
}

// Tx 返回绑定到当前连接池的事务，跨库调用返回错误。
func Tx(ctx context.Context, pool *pgxpool.Pool) (pgx.Tx, bool, error) {
	if err := CheckPool(ctx, pool); err != nil {
		return nil, false, err
	}
	if scope, ok := ctx.Value(transactionKey{}).(transactionScope); ok {
		return scope.tx, true, nil
	}
	return nil, false, nil
}

// Exec 在匹配连接池的事务作用域中执行；普通调用仍使用连接池。
func Exec(ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) (pgconn.CommandTag, error) {
	tx, joined, err := Tx(ctx, pool)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	if joined {
		return tx.Exec(ctx, sql, args...)
	}
	return pool.Exec(ctx, sql, args...)
}

// CheckPool 拒绝在已有事务中跨库调用或使用已结束的事务上下文；不能把事务的一部分静默独立提交。
func CheckPool(ctx context.Context, pool *pgxpool.Pool) error {
	if pool != nil {
		if scope, ok := ctx.Value(transactionKey{}).(transactionScope); ok {
			if scope.pool != pool {
				return fmt.Errorf("pg: transaction belongs to another pool")
			}
			if scope.state != nil && scope.state.closed.Load() {
				return pgx.ErrTxClosed
			}
			return nil
		}
	}
	return txscope.RequireOutside(ctx)
}

// InTx 沿用当前的同库事务；独立调用则开启事务。
func InTx(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	tx, joined, err := Tx(ctx, pool)
	if err != nil {
		return err
	}
	if joined {
		return fn(tx)
	}
	return pgx.BeginFunc(ctx, pool, fn)
}
