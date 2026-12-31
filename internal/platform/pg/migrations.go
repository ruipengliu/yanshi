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
	"github.com/jackc/pgx/v5/pgconn"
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

// MinCompatibleVersionPrefix 标记迁移向前兼容的最低内置版本号（Expand 迁移用于零停机滚动升级），
// 写法：-- yanshi:min-compatible-version=<N>。未声明或为 0 时默认不向前兼容旧进程（Fail-Closed）。
const MinCompatibleVersionPrefix = "-- yanshi:min-compatible-version="

// Migration 是已经校验版本号并按数值排序的一项迁移。
type Migration struct {
	Version              int32
	MinCompatibleVersion int32
	Name                 string
	SQL                  string
}

func parseMinCompatibleVersion(sql string) (int32, error) {
	for line := range strings.SplitSeq(sql, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "--") {
			break
		}
		if raw, ok := strings.CutPrefix(trimmed, MinCompatibleVersionPrefix); ok {
			v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
			if err != nil || v <= 0 {
				return 0, fmt.Errorf("bad min-compatible-version %q", raw)
			}
			return int32(v), nil
		}
	}
	return 0, nil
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
		sql := string(b)
		minCompat, err := parseMinCompatibleVersion(sql)
		if err != nil {
			return nil, fmt.Errorf("migration %s: %w", f, err)
		}
		if minCompat > int32(v) {
			return nil, fmt.Errorf("migration %s: min-compatible-version %d exceeds version %d", f, minCompat, v)
		}
		out = append(out, Migration{Version: int32(v), MinCompatibleVersion: minCompat, Name: f, SQL: sql})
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

func hasMinCompatColumn(ctx context.Context, db rowQuerier) (bool, error) {
	var has bool
	err := db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema = current_schema()
			  AND table_name = 'schema_migrations'
			  AND column_name = 'min_compatible_version'
		)`).Scan(&has)
	return has, err
}

// 已落库的版本必须严格匹配当前程序迁移序列的前缀；
// 仅在 allowForwardCompatible=true（运行态/就绪检查）时，允许数据库领先若干连续且显式声明
// min_compatible_version <= 当前程序最高版本的 Expand 迁移，以支持零停机滚动升级。
// 未知跳跃版本、历史缺口、未声明向前兼容的未来版本，以及旧程序执行 Migrate，均严格拒绝。
func remaining(ctx context.Context, db rowQuerier, all []Migration, allowForwardCompatible bool) ([]Migration, error) {
	hasCol, err := hasMinCompatColumn(ctx, db)
	if err != nil {
		return nil, err
	}
	var versions []int32
	var minCompats []int32
	if hasCol {
		if err := db.QueryRow(ctx, `
			SELECT coalesce(array_agg(version ORDER BY version), '{}'::int[]),
			       coalesce(array_agg(min_compatible_version ORDER BY version), '{}'::int[])
			FROM schema_migrations`).Scan(&versions, &minCompats); err != nil {
			return nil, err
		}
	} else {
		if err := db.QueryRow(ctx, "SELECT ARRAY(SELECT version FROM schema_migrations ORDER BY version)").Scan(&versions); err != nil {
			return nil, err
		}
	}
	common := min(len(versions), len(all))
	for i := range common {
		if all[i].Version != versions[i] {
			return nil, fmt.Errorf("pg: incompatible migration history at version %d", versions[i])
		}
	}
	if len(versions) > len(all) {
		if !allowForwardCompatible || !hasCol || len(all) == 0 {
			return nil, fmt.Errorf("pg: incompatible migration history at version %d", versions[len(all)])
		}
		maxLocal := all[len(all)-1].Version
		prev := maxLocal
		for i := len(all); i < len(versions); i++ {
			v := versions[i]
			compat := minCompats[i]
			if v != prev+1 || compat <= 0 || compat > maxLocal {
				return nil, fmt.Errorf("pg: incompatible migration history at version %d", v)
			}
			prev = v
		}
		return nil, nil
	}
	return all[len(versions):], nil
}

func recordMigration(ctx context.Context, exec interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, db rowQuerier, m Migration) error {
	hasCol, err := hasMinCompatColumn(ctx, db)
	if err != nil {
		return err
	}
	if hasCol {
		_, err = exec.Exec(ctx, `INSERT INTO schema_migrations (version, min_compatible_version) VALUES ($1, $2)`, m.Version, m.MinCompatibleVersion)
		return err
	}
	_, err = exec.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, m.Version)
	return err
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
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version int PRIMARY KEY, min_compatible_version int NOT NULL DEFAULT 0)`); err != nil {
		return err
	}
	todo, err := remaining(ctx, conn, all, false)
	if err != nil {
		return err
	}
	for _, m := range todo {
		if strings.HasPrefix(m.SQL, NoTransaction) {
			if _, err := conn.Exec(ctx, m.SQL); err != nil {
				return fmt.Errorf("migration %s: %w", m.Name, err)
			}
			if err := recordMigration(ctx, conn, conn, m); err != nil {
				return err
			}
			continue
		}
		err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, m.SQL); err != nil {
				return fmt.Errorf("migration %s: %w", m.Name, err)
			}
			return recordMigration(ctx, tx, tx, m)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// Pending 返回当前 schema 待应用的迁移；支持识别连续且显式声明向前兼容的 Expand 迁移，
// 仍严格拒绝未知跳跃版本、破坏性未来版本与历史缺口。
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
		todo, err = remaining(ctx, pool, todo, true)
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
