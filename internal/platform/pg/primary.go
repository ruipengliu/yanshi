package pg

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// CheckNotificationPools 在迁移前核对 LISTEN 直连和业务连接。地址可能经过
// 事务池，同名的克隆库也可能有相同的数据。用一次性的库内事务锁确认两条
// 路径在检查时确实通往同一个可写主库，不需要任何业务表或管理员权限。
func CheckNotificationPools(ctx context.Context, sql, direct *pgxpool.Pool) error {
	if direct.Stat().MaxConns() < 2 {
		return errors.New("pg: LISTEN and notification delivery require at least two connections")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := direct.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	_, err = checkNotificationConnection(ctx, sql, conn.Conn(), sql == direct)
	return err
}

func checkNotificationConnection(ctx context.Context, sql *pgxpool.Pool, conn *pgx.Conn, shared bool) (string, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	const probe = `SELECT current_schema(), NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean,
		pg_try_advisory_xact_lock(hashtextextended($1, 0))`
	key := rand.Text()
	var schema, other string
	var writable, locked bool
	if err := tx.QueryRow(ctx, probe, key).Scan(&schema, &writable, &locked); err != nil {
		return "", err
	}
	if schema == "" || !writable || !locked {
		return "", errors.New("pg: writable direct database required")
	}
	if shared {
		return schema, nil
	}
	if err := sql.QueryRow(ctx, probe, key).Scan(&other, &writable, &locked); err != nil {
		return "", err
	}
	if !writable || locked || other != schema {
		return "", errors.New("pg: SQL and LISTEN require the same writable database and schema")
	}
	return schema, nil
}

// WithAuthority 要求 LISTEN 与投递使用的物理连接在工作前证明与业务连接同库。
// 分片部署另传入已绑定的身份检查器。须在 Run 前设置。
func (n *Notifier) WithAuthority(sql *pgxpool.Pool, accept func(DatabaseID) bool) *Notifier {
	n.authority, n.accept = sql, accept
	return n
}

type notificationTarget struct {
	schema string
	shard  DatabaseID
}

func (n *Notifier) verifyConnection(ctx context.Context, conn *pgx.Conn) (notificationTarget, error) {
	var target notificationTarget
	if n.authority == nil && n.accept == nil {
		return target, nil
	}
	if n.authority == nil {
		return target, errors.New("pg: missing SQL authority")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	schema, err := checkNotificationConnection(ctx, n.authority, conn, n.authority == n.pool)
	if err != nil {
		return target, err
	}
	pending, err := Pending(ctx, conn)
	if err != nil || len(pending) != 0 {
		return target, errors.New("pg: unverified notification schema")
	}
	target.schema = schema
	if n.accept != nil {
		id, current, err := DatabaseIdentity(ctx, conn)
		if err != nil || current != schema || id.Instance == "" || !n.accept(id) {
			return target, errors.New("pg: unverified notification shard")
		}
		target.shard = id
	}
	return target, nil
}
