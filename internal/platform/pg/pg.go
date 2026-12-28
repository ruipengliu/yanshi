// Package pg 是 PostgreSQL 存储实现的公共部分：连接池、迁移与 LISTEN/NOTIFY 通知。
package pg

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	errPrimaryRequired    = errors.New("pg: writable primary required")
	errDurabilityRequired = errors.New("pg: writer requires fsync, full_page_writes and local WAL flush")
)

// 打开数据库时驱动错误可能带有整段配置或连接身份。只显示固定诊断，错误链保留给分类逻辑。
type openError struct {
	message string
	cause   error
}

func (e *openError) Error() string {
	for _, reason := range []error{errPrimaryRequired, errDurabilityRequired, context.DeadlineExceeded, context.Canceled} {
		if errors.Is(e.cause, reason) {
			return reason.Error()
		}
	}
	return e.message
}

func (e *openError) Unwrap() error { return e.cause }

// verifyWriter 核验实际物理连接。故障切换和角色配置可能改变新连接的有效值。
// 本地 WAL 刷盘只约束当前数据库，不证明远端副本的持久性。
func verifyWriter(ctx context.Context, conn *pgx.Conn) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var writable, durable bool
	err := conn.QueryRow(ctx, `SELECT NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean,
		current_setting('fsync')::boolean AND current_setting('full_page_writes')::boolean
		AND current_setting('synchronous_commit') IN ('on', 'local', 'remote_write', 'remote_apply')`).Scan(&writable, &durable)
	if err != nil {
		return err
	}
	if !writable {
		return errPrimaryRequired
	}
	if !durable {
		return errDurabilityRequired
	}
	return nil
}

func writerConfig(dsn string, direct bool) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, &openError{"pg: invalid connection configuration", err}
	}
	if cfg.ConnConfig.ConnectTimeout == 0 {
		cfg.ConnConfig.ConnectTimeout = 5 * time.Second
	}
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnLifetimeJitter = 5 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = 30 * time.Second
	cfg.AfterConnect = verifyWriter
	if direct {
		cfg.MaxConns = 4 // LISTEN、批量投递、迁移与重连
	}
	return cfg, nil
}

func setDefaultParam(params map[string]string, key, value string) {
	if _, ok := params[key]; !ok {
		params[key] = value
	}
}

// Open 创建连接池；schema 非空时所有连接使用该 schema（测试隔离用）。
func Open(ctx context.Context, dsn, schema string) (*pgxpool.Pool, error) {
	cfg, err := writerConfig(dsn, false)
	if err != nil {
		return nil, err
	}
	setDefaultParam(cfg.ConnConfig.RuntimeParams, "statement_timeout", "30000")
	setDefaultParam(cfg.ConnConfig.RuntimeParams, "lock_timeout", "5000")
	if schema != "" {
		// public 在后，跨 schema 共享的对象与扩展位于 public。
		cfg.ConnConfig.RuntimeParams["search_path"] = pgx.Identifier{schema}.Sanitize() + ", public"
	}
	return connect(ctx, cfg)
}

// OpenDirect 打开直连 PostgreSQL 的小连接池，供 LISTEN、批量投递与迁移锁使用。
// PgBouncer 事务池不保留会话状态，不能用于 LISTEN 或会话级 advisory lock。
func OpenDirect(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	cfg, err := writerConfig(dsn, true)
	if err != nil {
		return nil, err
	}
	return connect(ctx, cfg)
}

func newPool(ctx context.Context, cfg *pgxpool.Config) (*pgxpool.Pool, error) {
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, &openError{"pg: cannot initialize connection pool", err}
	}
	return pool, nil
}

func connect(ctx context.Context, cfg *pgxpool.Config) (*pgxpool.Pool, error) {
	pool, err := newPool(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, &openError{"pg: connection or writer check failed", err}
	}
	return pool, nil
}

// OpenShard 允许其他健康分片先启动。每条连接仍须在首次使用前通过写入检查。
func OpenShard(ctx context.Context, dsn string, direct bool) (*pgxpool.Pool, error) {
	cfg, err := writerConfig(dsn, direct)
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.ConnectTimeout = time.Second
	if !direct {
		setDefaultParam(cfg.ConnConfig.RuntimeParams, "statement_timeout", "2000")
		setDefaultParam(cfg.ConnConfig.RuntimeParams, "lock_timeout", "1000")
	}
	return newPool(ctx, cfg)
}

// IsUniqueViolation 判断错误是否为唯一约束冲突。
func IsUniqueViolation(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "23505"
}
