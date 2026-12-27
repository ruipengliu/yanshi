package pg

import (
	"cmp"
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrations embed.FS

// MigrateLock 是迁移所持会话级 advisory lock 的键（hashtext）。锁是全库范围的：迁移会创建扩展
// （CREATE EXTENSION 是库级操作），并发创建会冲突。
const MigrateLock = "yanshi_migrate"

// lockMigrations 取得迁移锁。轮询 pg_try_advisory_lock，而不是用 pg_advisory_lock 阻塞等待：阻塞等待的语句本身是一个
// 打开的事务，而持锁一方执行的 CREATE INDEX CONCURRENTLY 要等所有更早的事务结束，二者互相等待（死锁）。
func lockMigrations(ctx context.Context, conn *pgxpool.Conn) error {
	for {
		var ok bool
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext($1))`, MigrateLock).Scan(&ok); err != nil {
			return err
		}
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// NoTransaction 标记不能在事务中执行的迁移（如 CREATE INDEX CONCURRENTLY，大表上建索引不锁表）：写在迁移文件的
// 第一行。这样的迁移只能包含一条语句，并且须可以重复执行（如带 IF NOT EXISTS）：执行成功、记录版本之前进程退出时，
// 下次会再执行一遍。
const NoTransaction = "-- yanshi:no-transaction"

// Migration 是已经校验版本号并按数值排序的一项迁移。
type Migration struct {
	Version int32
	Name    string
	SQL     string
}

// LoadMigrations 供实际迁移和测试库快速建表共用，避免两种方式对顺序和重复版本有不同解释。
func LoadMigrations(fsys fs.FS) ([]Migration, error) {
	files, err := fs.Glob(fsys, "migrations/*.sql")
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, errors.New("pg: empty migration plan")
	}
	out := make([]Migration, 0, len(files))
	for _, f := range files {
		prefix, _, found := strings.Cut(strings.TrimPrefix(f, "migrations/"), "_")
		v, err := strconv.ParseInt(prefix, 10, 32)
		if !found || err != nil || v <= 0 {
			return nil, fmt.Errorf("migration %s: bad version prefix", f)
		}
		b, err := fs.ReadFile(fsys, f)
		if err != nil {
			return nil, err
		}
		out = append(out, Migration{Version: int32(v), Name: f, SQL: string(b)})
	}
	slices.SortFunc(out, func(a, b Migration) int { return cmp.Compare(a.Version, b.Version) })
	for i := 1; i < len(out); i++ {
		if out[i-1].Version == out[i].Version {
			return nil, fmt.Errorf("pg: duplicate migration version %d", out[i].Version)
		}
	}
	return out, nil
}

func MigrationsFS() fs.FS { return migrations }

// 内置计划编译后不再变化。分片健康检查只加载一次，仍然每次读取数据库的实际版本。
var builtinPlan = sync.OnceValues(func() ([]Migration, error) { return LoadMigrations(migrations) })

type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// 已落库的版本必须恰好构成当前程序迁移序列的前缀。未知版本和历史缺口
// 都可能表示部署错版或数据库恢复不完整，不能靠补跑旧 DDL 推测修复。
func remaining(ctx context.Context, db rowQuerier, all []Migration) ([]Migration, error) {
	var versions []int32
	if err := db.QueryRow(ctx, "SELECT ARRAY(SELECT version FROM schema_migrations ORDER BY version)").Scan(&versions); err != nil {
		return nil, err
	}
	for i, v := range versions {
		if i >= len(all) || all[i].Version != v {
			return nil, fmt.Errorf("pg: incompatible migration history at version %d", v)
		}
	}
	return all[len(versions):], nil
}

// Migrate 在持有全库迁移锁时校验历史并依次应用缺失版本。
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return migrate(ctx, pool, builtinPlan)
}

// MigrateFS 要求提供完整迁移历史。每个迁移在自己的事务中执行并记录版本，标记了 NoTransaction 的除外。
func MigrateFS(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) error {
	return migrate(ctx, pool, func() ([]Migration, error) { return LoadMigrations(fsys) })
}

func migrate(ctx context.Context, pool *pgxpool.Pool, plan func() ([]Migration, error)) error {
	all, err := plan()
	if err != nil {
		return err
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if err := lockMigrations(ctx, conn); err != nil {
		return err
	}
	defer func() {
		// 取消不能跳过释放会话锁。无法确认解锁时绝不能将这条连接放回池中。
		unlock, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		var released bool
		if err := conn.QueryRow(unlock, `SELECT pg_advisory_unlock(hashtext($1))`, MigrateLock).Scan(&released); err != nil || !released {
			_ = conn.Conn().Close(unlock)
		}
	}()
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version int PRIMARY KEY)`); err != nil {
		return err
	}
	todo, err := remaining(ctx, conn, all)
	if err != nil {
		return err
	}
	for _, m := range todo {
		if strings.HasPrefix(m.SQL, NoTransaction) {
			if _, err := conn.Exec(ctx, m.SQL); err != nil {
				return fmt.Errorf("migration %s: %w", m.Name, err)
			}
			if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, m.Version); err != nil {
				return err
			}
			continue
		}
		err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, m.SQL); err != nil {
				return fmt.Errorf("migration %s: %w", m.Name, err)
			}
			_, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, m.Version)
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// Pending 返回当前 schema 待应用的迁移，拒绝未知或不连续的数据库历史。
func Pending(ctx context.Context, pool rowQuerier) ([]string, error) {
	return pending(ctx, pool, builtinPlan)
}

func PendingFS(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) ([]string, error) {
	return pending(ctx, pool, func() ([]Migration, error) { return LoadMigrations(fsys) })
}

func pending(ctx context.Context, pool rowQuerier, plan func() ([]Migration, error)) ([]string, error) {
	todo, err := plan()
	if err != nil {
		return nil, err
	}
	var exists bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass(format('%I.schema_migrations',current_schema())) IS NOT NULL`).Scan(&exists); err != nil {
		return nil, err
	}
	if exists {
		todo, err = remaining(ctx, pool, todo)
		if err != nil {
			return nil, err
		}
	}
	var out []string
	for _, m := range todo {
		out = append(out, m.Name)
	}
	return out, nil
}
