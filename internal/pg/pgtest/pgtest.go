// Package pgtest 为测试提供隔离的 PostgreSQL schema。
//
// 需要设置 YANSHI_TEST_PG（make test 会启动 docker compose 依赖并设置它）；未设置时跳过。
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/jackc/pgx/v5/pgxpool"

	"yanshi/internal/pg"
)

// DSN 返回测试数据库地址；未配置时跳过测试。
func DSN(t testing.TB) string {
	dsn := os.Getenv("YANSHI_TEST_PG")
	if dsn == "" {
		t.Skip("YANSHI_TEST_PG not set; run `make test` (starts docker compose deps)")
	}
	return dsn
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
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "t_" + hex.EncodeToString(b[:])

	admin, err := pg.Open(ctx, dsn, "")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	pool, err := pg.Open(ctx, dsn, schema)
	if err != nil {
		t.Fatal(err)
	}
	if err := pg.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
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
		admin.Close()
	})
	return pool, n
}

// Database 创建可清理的真实 database，不能用 schema 模拟事务与通知的库边界。
// Docker 的测试角色具有 CREATEDB；每组测试可在这两个数据库内继续用 FreshAt 隔离种子。
func Database(t testing.TB) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pg.Open(ctx, DSN(t), "")
	if err != nil {
		t.Fatal(err)
	}
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	name := "yanshi_test_" + hex.EncodeToString(random[:])
	quoted := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+quoted); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer admin.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+quoted+" WITH (FORCE)"); err != nil {
			t.Errorf("drop test database: %v", err)
		}
	})
	config, err := pgx.ParseConfig(DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	// 保留原地址的全部参数（含 TLS），只覆盖 database。
	dsn := config.ConnString()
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
		return u.String()
	}
	return dsn + " dbname=" + name
}

func FreshDatabase(t testing.TB) (*pgxpool.Pool, *pg.Notifier) {
	t.Helper()
	return FreshAt(t, Database(t))
}
