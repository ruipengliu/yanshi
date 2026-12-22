// Package pgtest 为测试提供隔离的 PostgreSQL schema。
//
// 需要设置 YANSHI_TEST_PG（make test 会启动 docker compose 依赖并设置它）；未设置时跳过。
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"yanshi/internal/pg"
)

var (
	extensionRE    = regexp.MustCompile(`(?im)^\s*CREATE\s+EXTENSION\s+IF\s+NOT\s+EXISTS\s+vector\b[^;]*;\s*$`)
	concurrentlyRE = regexp.MustCompile(`(?i)\bCREATE\s+(UNIQUE\s+)?INDEX\s+CONCURRENTLY\b`)

	bootstrapOnce sync.Once
	bootstrapSQL  string
	bootstrapErr  error

	dbMu      sync.Mutex
	dbEntries = map[string]*dbEntry{}
)

type dbEntry struct {
	mu           sync.Mutex
	admin        *pgxpool.Pool
	bootstrapped bool
}

// DSN 返回测试数据库地址；未配置时跳过测试。
func DSN(t testing.TB) string {
	dsn := os.Getenv("YANSHI_TEST_PG")
	if dsn == "" {
		t.Skip("YANSHI_TEST_PG not set; run `make test` (starts docker compose deps)")
	}
	return dsn
}

func randHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// openPool 打开测试连接池，仅在连接级别关闭 synchronous_commit，不影响服务器配置与压测。
func openPool(ctx context.Context, dsn, schema string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.RuntimeParams["synchronous_commit"] = "off"
	if schema != "" {
		// public 在后：扩展（如 pgvector）安装在 public 中，所有 schema 共用。
		cfg.ConnConfig.RuntimeParams["search_path"] = schema + ", public"
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// loadFastBootstrapSQL 预编译空 schema 单事务建表脚本。
// 空表上 CONCURRENTLY 建索引会等待全库旧事务结束并触发全局迁移锁轮询；扩展由每个库首次真实 pg.Migrate 装入 public。
func loadFastBootstrapSQL() (string, error) {
	bootstrapOnce.Do(func() {
		fsys := pg.MigrationsFS()
		files, err := fs.Glob(fsys, "migrations/*.sql")
		if err != nil {
			bootstrapErr = err
			return
		}
		sort.Strings(files)
		var buf strings.Builder
		var versions []string
		buf.WriteString("BEGIN;\nCREATE TABLE schema_migrations (version int PRIMARY KEY);\n")
		for _, f := range files {
			v, err := strconv.Atoi(strings.SplitN(strings.TrimPrefix(f, "migrations/"), "_", 2)[0])
			if err != nil {
				bootstrapErr = fmt.Errorf("migration %s: bad version prefix", f)
				return
			}
			b, err := fs.ReadFile(fsys, f)
			if err != nil {
				bootstrapErr = err
				return
			}
			sql := extensionRE.ReplaceAllString(string(b), "")
			sql = concurrentlyRE.ReplaceAllString(sql, "CREATE ${1}INDEX")
			sql = strings.TrimSpace(sql)
			buf.WriteString("\n-- ")
			buf.WriteString(f)
			buf.WriteByte('\n')
			buf.WriteString(sql)
			if sql != "" && !strings.HasSuffix(sql, ";") {
				buf.WriteByte(';')
			}
			buf.WriteByte('\n')
			versions = append(versions, fmt.Sprintf("(%d)", v))
		}
		if len(versions) > 0 {
			buf.WriteString("\nINSERT INTO schema_migrations (version) VALUES ")
			buf.WriteString(strings.Join(versions, ","))
			buf.WriteString(";\n")
		}
		buf.WriteString("COMMIT;\n")
		bootstrapSQL = buf.String()
	})
	return bootstrapSQL, bootstrapErr
}

// ensureDB 复用每个 DSN 的管理连接池，并确保该库首次运行过真实 pg.Migrate（安装扩展并验证迁移链路）。
func ensureDB(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	dbMu.Lock()
	entry := dbEntries[dsn]
	if entry == nil {
		entry = &dbEntry{}
		dbEntries[dsn] = entry
	}
	dbMu.Unlock()

	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.admin == nil {
		admin, err := openPool(ctx, dsn, "", 8)
		if err != nil {
			return nil, err
		}
		entry.admin = admin
	}
	if !entry.bootstrapped {
		suffix, err := randHex(6)
		if err != nil {
			return nil, err
		}
		bootSchema := "_pgtest_boot_" + suffix
		if _, err := entry.admin.Exec(ctx, "CREATE SCHEMA "+bootSchema); err != nil {
			return nil, err
		}
		defer func() {
			_, _ = entry.admin.Exec(context.WithoutCancel(ctx), "DROP SCHEMA IF EXISTS "+bootSchema+" CASCADE")
		}()
		bootPool, err := openPool(ctx, dsn, bootSchema, 2)
		if err != nil {
			return nil, err
		}
		err = pg.Migrate(ctx, bootPool)
		bootPool.Close()
		if err != nil {
			return nil, err
		}
		entry.bootstrapped = true
	}
	return entry.admin, nil
}

func evictDB(dsn string) {
	dbMu.Lock()
	entry := dbEntries[dsn]
	delete(dbEntries, dsn)
	dbMu.Unlock()
	if entry == nil {
		return
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.admin != nil {
		entry.admin.Close()
		entry.admin = nil
	}
}

// AwaitXminHorizon 等调用前已分配的事务全部结束。pg_snapshot_xmin 是整个集群的水位，其他测试包在别的
// schema 或 database 里未结束的事务也会压住它；断言"此前提交的行已越过水位、可被清理"之前先调用。
func AwaitXminHorizon(t testing.TB, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	var target string
	if err := pool.QueryRow(ctx, `SELECT pg_snapshot_xmax(pg_current_snapshot())::text`).Scan(&target); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		var passed bool
		if err := pool.QueryRow(ctx, `SELECT pg_snapshot_xmin(pg_current_snapshot()) >= $1::xid8`, target).Scan(&passed); err != nil {
			t.Fatal(err)
		}
		if passed {
			return
		}
		if time.Now().After(deadline) {
			var holders string
			_ = pool.QueryRow(ctx, `SELECT coalesce(string_agg(format('pid=%s db=%s state=%s', pid, datname, state), '; '), '')
				FROM pg_stat_activity WHERE backend_xid IS NOT NULL AND pid <> pg_backend_pid()`).Scan(&holders)
			t.Fatalf("事务水位 30 秒内未越过 %s，持有事务的连接：%s", target, holders)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Fresh 创建一个独立 schema、完成迁移，并启动 Notifier；测试结束时清理。
func Fresh(t testing.TB) (*pgxpool.Pool, *pg.Notifier) {
	t.Helper()
	return FreshAt(t, DSN(t))
}

// FreshAt 在指定数据库中隔离 schema；双库测试的两个地址必须来自不同的 Database。
func FreshAt(t testing.TB, dsn string) (*pgxpool.Pool, *pg.Notifier) {
	t.Helper()
	ctx := context.Background()
	fastSQL, err := loadFastBootstrapSQL()
	if err != nil {
		t.Fatalf("prepare bootstrap sql: %v", err)
	}
	admin, err := ensureDB(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	suffix, err := randHex(6)
	if err != nil {
		t.Fatal(err)
	}
	schema := "t_" + suffix
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	pool, err := openPool(ctx, dsn, schema, 0)
	if err != nil {
		_, _ = admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		t.Fatal(err)
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		pool.Close()
		_, _ = admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		t.Fatal(err)
	}
	_, execErr := conn.Conn().PgConn().Exec(ctx, fastSQL).ReadAll()
	conn.Release()
	if execErr != nil {
		pool.Close()
		_, _ = admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		t.Fatalf("fast bootstrap: %v", execErr)
	}
	nctx, cancel := context.WithCancel(ctx)
	n := pg.NewNotifier(pool, nil)
	done := make(chan struct{})
	go func() { n.Run(nctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		<-done
		pool.Close()
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	})
	return pool, n
}

// Database 创建可清理的真实 database，不能用 schema 模拟事务与通知的库边界。
// Docker 的测试角色具有 CREATEDB；每组测试可在这两个数据库内继续用 FreshAt 隔离种子。
func Database(t testing.TB) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := ensureDB(ctx, DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	suffix, err := randHex(8)
	if err != nil {
		t.Fatal(err)
	}
	name := "yanshi_test_" + suffix
	quoted := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+quoted); err != nil {
		t.Fatal(err)
	}
	config, err := pgx.ParseConfig(DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	// 保留原地址的全部参数（含 TLS），只覆盖 database。
	dsn := config.ConnString()
	var dbDSN string
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		u.Path = "/" + name
		q := u.Query()
		q.Del("dbname")
		q.Del("database")
		u.RawQuery = q.Encode()
		dbDSN = u.String()
	} else {
		dbDSN = dsn + " dbname=" + name
	}
	t.Cleanup(func() {
		evictDB(dbDSN)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+quoted+" WITH (FORCE)"); err != nil {
			t.Errorf("drop test database: %v", err)
		}
	})
	return dbDSN
}

func FreshDatabase(t testing.TB) (*pgxpool.Pool, *pg.Notifier) {
	t.Helper()
	return FreshAt(t, Database(t))
}
