// Package pgtest 为测试提供隔离的 PostgreSQL schema。
//
// 需要设置 YANSHI_TEST_PG（make test 会启动 docker compose 依赖并设置它）；未设置时跳过。
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

var (
	shardIdentityRE   = regexp.MustCompile(`(?is)CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+public\.shard_identity\s*\(.*?\);\s*`)
	concurrentlyRE    = regexp.MustCompile(`(?i)\bCREATE\s+(UNIQUE\s+)?INDEX\s+CONCURRENTLY\b`)
	validSchemaNameRE = regexp.MustCompile(`^t_[0-9a-f]+$`)

	bootstrapOnce     sync.Once
	bootstrapSQL      string
	bootstrapMigCount int
	bootstrapMigSum   int64
	bootstrapErr      error

	dbMu      sync.Mutex
	dbEntries = map[string]*dbEntry{}

	freeDBMu         sync.Mutex
	freeDBs          []pooledDB
	sweepStaleDBOnce sync.Once
)

type pooledDB struct {
	name   string
	quoted string
	dsn    string
}

const smallDirtyTableBytes = 256 * 1024

type dbEntry struct {
	mu             sync.Mutex
	admin          *pgxpool.Pool
	bootstrapped   bool
	baselineTables int
	freeMu         sync.Mutex
	freeSchemas    []string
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

// 只有可丢失的本地夹具允许异步提交。演练及显式指定的写入端点必须等待 WAL 落盘。
type commitMode string

const (
	synchronous commitMode = "on"
	disposable  commitMode = "off"
)

func openPool(ctx context.Context, dsn, schema string, maxConns int32, mode commitMode, tracer pgx.QueryTracer) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.Tracer = tracer
	cfg.ConnConfig.RuntimeParams["synchronous_commit"] = string(mode)
	if schema != "" {
		// public 在后：跨 schema 共享的公共对象（如 public.shard_identity）与扩展位于 public 中。
		cfg.ConnConfig.RuntimeParams["search_path"] = schema + ", public"
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	if schema == "" && maxConns >= 4 {
		// 管理连接池至少保持一条连接，便于跨进程清理 stale 池化库时由 PostgreSQL 拒绝删除仍在使用的库。
		cfg.MinConns = 1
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
// 空表上 CONCURRENTLY 建索引会等待全库旧事务结束并触发全局迁移锁轮询；扩展与 public.shard_identity 由每个库首次真实 pg.Migrate 创建，
// 避免并发初始化争抢 pg_type_typname_nsp_index。
func loadFastBootstrapSQL() (string, error) {
	bootstrapOnce.Do(func() {
		plan, err := pg.LoadMigrations(pg.MigrationsFS())
		if err != nil {
			bootstrapErr = err
			return
		}
		var buf strings.Builder
		var versions []string
		var migSum int64
		buf.WriteString("BEGIN;\nCREATE TABLE schema_migrations (version int PRIMARY KEY);\n")
		for _, m := range plan {
			v, f := m.Version, m.Name
			sql := shardIdentityRE.ReplaceAllString(m.SQL, "")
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
			migSum += int64(v)
		}
		if len(versions) > 0 {
			buf.WriteString("\nINSERT INTO schema_migrations (version) VALUES ")
			buf.WriteString(strings.Join(versions, ","))
			buf.WriteString(";\n")
		}
		buf.WriteString("COMMIT;\n")
		bootstrapSQL = buf.String()
		bootstrapMigCount = len(plan)
		bootstrapMigSum = migSum
	})
	return bootstrapSQL, bootstrapErr
}

// ensureDB 复用每个 DSN 的管理连接池，并确保该库首次运行过真实 pg.Migrate（安装扩展、创建 public.shard_identity 并记录基线表数）。
func ensureDB(ctx context.Context, dsn string) (*dbEntry, error) {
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
		admin, err := openPool(ctx, dsn, "", 8, synchronous, nil)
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
		bootPool, err := openPool(ctx, dsn, bootSchema, 2, synchronous, nil)
		if err != nil {
			return nil, err
		}
		err = pg.Migrate(ctx, bootPool)
		if err != nil {
			bootPool.Close()
			return nil, err
		}
		var tableCount int
		err = bootPool.QueryRow(ctx, `
			SELECT count(*) FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = current_schema() AND c.relkind = 'r'`).Scan(&tableCount)
		bootPool.Close()
		if err != nil {
			return nil, fmt.Errorf("count baseline tables: %w", err)
		}
		entry.baselineTables = tableCount
		entry.bootstrapped = true
	}
	return entry, nil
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
	entry.freeMu.Lock()
	entry.freeSchemas = nil
	entry.freeMu.Unlock()
	if entry.admin != nil {
		entry.admin.Close()
		entry.admin = nil
	}
}

// recycleOrDropSchema 回收未修改表结构与迁移版本的 schema：小脏表用 DELETE（零新文件落盘），大脏表用 TRUNCATE，
// 并将所有序列重置到初始未调用态 1；若表数或迁移记录被改动则直接销毁。
func recycleOrDropSchema(entry *dbEntry, schema string) {
	ctx := context.Background()
	if !validSchemaNameRE.MatchString(schema) {
		_, _ = entry.admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		return
	}
	sql := fmt.Sprintf(`
DO $do$
DECLARE
	s CONSTANT text := '%s';
	tbl_count int;
	mig_count int;
	mig_sum bigint;
	r record;
	has_rows boolean;
BEGIN
	SELECT count(*) INTO tbl_count
	FROM pg_class c
	JOIN pg_namespace n ON n.oid = c.relnamespace
	WHERE n.nspname = s AND c.relkind = 'r';
	IF tbl_count <> %d THEN
		RAISE EXCEPTION 'schema table count %% <> baseline %%', tbl_count, %d;
	END IF;

	EXECUTE format('SELECT count(*), coalesce(sum(version), 0)::bigint FROM %%I.schema_migrations', s)
		INTO mig_count, mig_sum;
	IF mig_count <> %d OR mig_sum <> %d THEN
		RAISE EXCEPTION 'schema migrations mismatch';
	END IF;

	-- 回收时先复位围栏，避免清理数据时命中上一用例的封写状态。
	EXECUTE format('UPDATE %%I.slot_fences SET state = '''', target_shard = 0, generation = 0,
		peer_id = NULL, move_id = NULL, incoming_id = NULL, move_size = NULL, bound = false, slot_id = gen_random_uuid() WHERE state <> '''' OR generation <> 0 OR bound', s);
	FOR r IN
		SELECT c.oid, c.relname
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = s AND c.relkind = 'r' AND c.relname NOT IN ('schema_migrations', 'outbox_stream', 'slot_fences')
	LOOP
		EXECUTE format('SELECT EXISTS (SELECT 1 FROM %%I.%%I LIMIT 1)', s, r.relname) INTO has_rows;
		IF has_rows THEN
			IF pg_relation_size(r.oid) <= %d THEN
				BEGIN
					EXECUTE format('DELETE FROM %%I.%%I', s, r.relname);
				EXCEPTION WHEN foreign_key_violation THEN
					EXECUTE format('TRUNCATE TABLE %%I.%%I RESTART IDENTITY CASCADE', s, r.relname);
				END;
			ELSE
				EXECUTE format('TRUNCATE TABLE %%I.%%I RESTART IDENTITY CASCADE', s, r.relname);
			END IF;
		END IF;
	END LOOP;

	-- outbox_stream 由 0001_init.sql 预置单行，回收时重建为默认值以获得全新 epoch 与 cursor_key。
	EXECUTE format('DELETE FROM %%I.outbox_stream', s);
	EXECUTE format('INSERT INTO %%I.outbox_stream (singleton) VALUES (true)', s);

	FOR r IN
		SELECT c.relname
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = s AND c.relkind = 'S'
	LOOP
		PERFORM setval(format('%%I.%%I', s, r.relname), 1, false);
	END LOOP;
END $do$;`, schema, entry.baselineTables, entry.baselineTables, bootstrapMigCount, bootstrapMigSum, smallDirtyTableBytes)
	if _, err := entry.admin.Exec(ctx, sql); err != nil {
		_, _ = entry.admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		return
	}
	entry.freeMu.Lock()
	entry.freeSchemas = append(entry.freeSchemas, schema)
	entry.freeMu.Unlock()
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

// Fresh 创建一个独立 schema、完成迁移，并启动 Notifier；测试结束时清理或回收到干净池。
func Fresh(t testing.TB) (*pgxpool.Pool, *pg.Notifier) {
	t.Helper()
	return freshAt(t, DSN(t), disposable, nil)
}

// FreshAt 在指定数据库中隔离 schema，所有连接均使用 synchronous_commit=on，适用于持久性演练。
func FreshAt(t testing.TB, dsn string) (*pgxpool.Pool, *pg.Notifier) {
	t.Helper()
	return freshAt(t, dsn, synchronous, nil)
}

// FreshAtTraced 在业务池上观察阶段耗时，管理连接与迁移使用各自的连接池。
func FreshAtTraced(t testing.TB, dsn string, tracer pgx.QueryTracer) (*pgxpool.Pool, *pg.Notifier) {
	t.Helper()
	return freshAt(t, dsn, synchronous, tracer)
}

func freshAt(t testing.TB, dsn string, mode commitMode, tracer pgx.QueryTracer) (*pgxpool.Pool, *pg.Notifier) {
	t.Helper()
	ctx := context.Background()
	fastSQL, err := loadFastBootstrapSQL()
	if err != nil {
		t.Fatalf("prepare bootstrap sql: %v", err)
	}
	entry, err := ensureDB(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	var schema string
	entry.freeMu.Lock()
	if n := len(entry.freeSchemas); n > 0 {
		schema = entry.freeSchemas[n-1]
		entry.freeSchemas = entry.freeSchemas[:n-1]
	}
	entry.freeMu.Unlock()

	created := false
	if schema == "" {
		suffix, err := randHex(6)
		if err != nil {
			t.Fatal(err)
		}
		schema = "t_" + suffix
		if _, err := entry.admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
			t.Fatal(err)
		}
		created = true
	}
	pool, err := openPool(ctx, dsn, schema, 0, mode, tracer)
	if err != nil {
		_, _ = entry.admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		t.Fatal(err)
	}
	if created {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			pool.Close()
			_, _ = entry.admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
			t.Fatal(err)
		}
		_, execErr := conn.Conn().PgConn().Exec(ctx, fastSQL).ReadAll()
		conn.Release()
		if execErr != nil {
			pool.Close()
			_, _ = entry.admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
			t.Fatalf("fast bootstrap: %v", execErr)
		}
	}
	nctx, cancel := context.WithCancel(ctx)
	n := pg.NewNotifier(pool, nil)
	done := make(chan struct{})
	go func() { n.Run(nctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		<-done
		pool.Close()
		if t.Failed() {
			_, _ = entry.admin.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
			return
		}
		recycleOrDropSchema(entry, schema)
	})
	return pool, n
}

func sweepStalePooledDBs(rootAdmin *pgxpool.Pool) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rows, err := rootAdmin.Query(ctx, `SELECT datname FROM pg_database WHERE datname LIKE 'yanshi_test_pool_%' ORDER BY datname`)
	if err != nil {
		return
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return
	}
	cutoff := time.Now().Unix() - 600
	swept := 0
	for _, name := range names {
		// 格式：yanshi_test_pool_<unix>_<12位hex>
		parts := strings.Split(name, "_")
		if len(parts) != 5 {
			continue
		}
		ts, err := strconv.ParseInt(parts[3], 10, 64)
		if err != nil || ts > cutoff {
			continue
		}
		// 不带 WITH (FORCE)：若其他测试进程仍持有 MinConns=1 连接，PostgreSQL 原生拒绝删除。
		// 单进程最多顺带回收 4 个过期库，避免连续 DROP DATABASE 触发全局检查点风暴拖慢当前测试。
		quoted := pgx.Identifier{name}.Sanitize()
		_, _ = rootAdmin.Exec(ctx, "DROP DATABASE IF EXISTS "+quoted)
		swept++
		if swept >= 4 || ctx.Err() != nil {
			break
		}
	}
}

func dropPooledDB(rootAdmin *pgxpool.Pool, db pooledDB) {
	evictDB(db.dsn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, _ = rootAdmin.Exec(ctx, "DROP DATABASE IF EXISTS "+db.quoted+" WITH (FORCE)")
}

func recycleOrDropDB(rootAdmin *pgxpool.Pool, db pooledDB) {
	dbMu.Lock()
	entry := dbEntries[db.dsn]
	dbMu.Unlock()
	if entry == nil {
		dropPooledDB(rootAdmin, db)
		return
	}
	entry.mu.Lock()
	admin := entry.admin
	bootstrapped := entry.bootstrapped
	entry.mu.Unlock()
	if admin == nil || !bootstrapped {
		// 未走过 FreshAt 的裸库（例如直接往 public 跑迁移的测试）不回收，直接销毁。
		dropPooledDB(rootAdmin, db)
		return
	}
	entry.freeMu.Lock()
	knownSchemas := append([]string{}, entry.freeSchemas...)
	entry.freeMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var publicTables, extraSchemas, activeConns int
	if err := admin.QueryRow(ctx, `
		SELECT count(*) FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relkind = 'r' AND c.relname <> 'shard_identity'`).Scan(&publicTables); err != nil || publicTables != 0 {
		dropPooledDB(rootAdmin, db)
		return
	}
	if err := admin.QueryRow(ctx, `
		SELECT count(*) FROM pg_namespace
		WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema' AND nspname <> 'public'
		  AND NOT (nspname = ANY($1::text[]))`, knownSchemas).Scan(&extraSchemas); err != nil || extraSchemas != 0 {
		dropPooledDB(rootAdmin, db)
		return
	}
	if err := admin.QueryRow(ctx, `
		SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND pid <> pg_backend_pid()
		  AND (state <> 'idle' OR backend_xid IS NOT NULL)`).Scan(&activeConns); err != nil || activeConns != 0 {
		dropPooledDB(rootAdmin, db)
		return
	}
	if _, err := admin.Exec(ctx, `DELETE FROM public.shard_identity`); err != nil {
		dropPooledDB(rootAdmin, db)
		return
	}
	freeDBMu.Lock()
	freeDBs = append(freeDBs, db)
	freeDBMu.Unlock()
}

// Database 创建或复用可清理的真实 database，不能用 schema 模拟事务与通知的库边界。
// Docker 的测试角色具有 CREATEDB；每组测试可在这两个数据库内继续用 FreshAt 隔离种子。
func Database(t testing.TB) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	rootEntry, err := ensureDB(ctx, DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	rootAdmin := rootEntry.admin
	sweepStaleDBOnce.Do(func() {
		sweepStalePooledDBs(rootAdmin)
	})

	var db pooledDB
	freeDBMu.Lock()
	if n := len(freeDBs); n > 0 {
		db = freeDBs[n-1]
		freeDBs = freeDBs[:n-1]
	}
	freeDBMu.Unlock()

	if db.dsn == "" {
		suffix, err := randHex(6)
		if err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("yanshi_test_pool_%d_%s", time.Now().Unix(), suffix)
		quoted := pgx.Identifier{name}.Sanitize()
		if _, err := rootAdmin.Exec(ctx, "CREATE DATABASE "+quoted); err != nil {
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
		db = pooledDB{name: name, quoted: quoted, dsn: dbDSN}
	}
	t.Cleanup(func() {
		if t.Failed() {
			dropPooledDB(rootAdmin, db)
			return
		}
		recycleOrDropDB(rootAdmin, db)
	})
	return db.dsn
}

func FreshDatabase(t testing.TB) (*pgxpool.Pool, *pg.Notifier) {
	t.Helper()
	return freshAt(t, Database(t), disposable, nil)
}
