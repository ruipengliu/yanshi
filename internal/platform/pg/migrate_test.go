package pg_test

import (
	"context"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

// TestMigrateFS：迁移可重复执行；标记 NoTransaction 的迁移在事务之外执行（CREATE INDEX CONCURRENTLY 在事务中会失败）；
// Pending 报告尚未应用的迁移。
func TestMigrateFS(t *testing.T) {
	ctx := context.Background()
	pool, _ := pgtest.Fresh(t) // 已应用全部内置迁移
	if pending, err := pg.Pending(ctx, pool); err != nil || len(pending) != 0 {
		t.Fatalf("pending after migrate = %v, %v", pending, err)
	}
	fsys := fstest.MapFS{
		"migrations/9001_table.sql": {Data: []byte("CREATE TABLE mig_t (id int);\nINSERT INTO mig_t VALUES (1);\n")},
		"migrations/9002_index.sql": {Data: []byte(pg.NoTransaction + "\nCREATE INDEX CONCURRENTLY IF NOT EXISTS mig_t_id ON mig_t (id);\n")},
	}
	pending, err := pg.PendingFS(ctx, pool, fsys)
	if err != nil || !slices.Equal(pending, []string{"migrations/9001_table.sql", "migrations/9002_index.sql"}) {
		t.Fatalf("pending = %v, %v", pending, err)
	}
	for range 2 {
		if err := pg.MigrateFS(ctx, pool, fsys); err != nil {
			t.Fatal(err)
		}
	}
	var rows, valid int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM mig_t`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("migration applied %d times (err %v)", rows, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
		WHERE c.relname = 'mig_t_id' AND i.indisvalid`).Scan(&valid); err != nil || valid != 1 {
		t.Fatalf("concurrent index valid = %d (err %v)", valid, err)
	}
	if pending, err := pg.PendingFS(ctx, pool, fsys); err != nil || len(pending) != 0 {
		t.Fatalf("pending after migrate = %v, %v", pending, err)
	}
	// 失败的迁移整体回滚，不记录版本。
	bad := fstest.MapFS{"migrations/9003_bad.sql": {Data: []byte("CREATE TABLE mig_u (id int);\nSELECT no_such_function();\n")}}
	if err := pg.MigrateFS(ctx, pool, bad); err == nil {
		t.Fatal("broken migration succeeded")
	}
	var exists bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('mig_u') IS NOT NULL`).Scan(&exists); err != nil || exists {
		t.Fatalf("partial migration left behind (exists %v, err %v)", exists, err)
	}
	if pending, _ := pg.PendingFS(ctx, pool, bad); len(pending) != 1 {
		t.Fatalf("failed migration recorded as applied: pending %v", pending)
	}
}

// TestFastBootstrapMatchesMigrate 验证 pgtest.Fresh 的单事务空 schema 快速建表与真实 pg.Migrate 结果完全一致。
func TestFastBootstrapMatchesMigrate(t *testing.T) {
	ctx := context.Background()
	dsn := pgtest.DSN(t)
	// 先创建两次 Fresh，确保 fastPool 走快速建表路径且库内已安装扩展。
	_, _ = pgtest.Fresh(t)
	fastPool, _ := pgtest.Fresh(t)

	admin, err := pg.Open(ctx, dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	realSchema := "t_real_migrate_check"
	if _, err := admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+realSchema+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+realSchema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+realSchema+" CASCADE")
	})
	realPool, err := pg.Open(ctx, dsn, realSchema)
	if err != nil {
		t.Fatal(err)
	}
	defer realPool.Close()
	if err := pg.Migrate(ctx, realPool); err != nil {
		t.Fatal(err)
	}

	if pending, err := pg.Pending(ctx, fastPool); err != nil || len(pending) != 0 {
		t.Fatalf("pending on fast bootstrap = %v, %v", pending, err)
	}
	if err := pg.Migrate(ctx, fastPool); err != nil {
		t.Fatalf("Migrate on fast bootstrap schema failed: %v", err)
	}

	const columnQuery = `
		SELECT table_name || '|' || column_name || '|' || ordinal_position || '|' || data_type || '|' || udt_name || '|' || is_nullable || '|' || coalesce(column_default, '')
		FROM information_schema.columns
		WHERE table_schema = current_schema()
		ORDER BY table_name, ordinal_position`
	realCols, err := readCatalogStrings(ctx, realPool, columnQuery)
	if err != nil {
		t.Fatal(err)
	}
	fastCols, err := readCatalogStrings(ctx, fastPool, columnQuery)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(realCols, fastCols) {
		t.Fatalf("columns differ between pg.Migrate (%d) and pgtest.Fresh (%d)", len(realCols), len(fastCols))
	}

	const indexQuery = `
		SELECT i.tablename || '|' || i.indexname || '|' || regexp_replace(i.indexdef, '\m' || current_schema() || '\.', '', 'g') || '|' || ix.indisvalid || '|' || ix.indisunique
		FROM pg_indexes i
		JOIN pg_class c ON c.relname = i.indexname
		JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = i.schemaname
		JOIN pg_index ix ON ix.indexrelid = c.oid
		WHERE i.schemaname = current_schema()
		ORDER BY i.tablename, i.indexname`
	realIdxs, err := readCatalogStrings(ctx, realPool, indexQuery)
	if err != nil {
		t.Fatal(err)
	}
	fastIdxs, err := readCatalogStrings(ctx, fastPool, indexQuery)
	if err != nil {
		t.Fatal(err)
	}
	var invalidCount int
	if err := fastPool.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_index ix
		JOIN pg_class c ON c.oid = ix.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND NOT ix.indisvalid`).Scan(&invalidCount); err != nil || invalidCount != 0 {
		t.Fatalf("invalid indexes in fast bootstrap = %d, err = %v", invalidCount, err)
	}
	if !slices.Equal(realIdxs, fastIdxs) {
		t.Fatalf("indexes differ between pg.Migrate (%d) and pgtest.Fresh (%d)", len(realIdxs), len(fastIdxs))
	}
}

// TestSchemaRecyclingResetsDataAndSequences 验证 pgtest 回收干净 schema 时会清空数据并将序列重置为 1，
// 且被修改表结构的 schema 会被销毁而不会进入回收池。
func TestSchemaRecyclingResetsDataAndSequences(t *testing.T) {
	ctx := context.Background()
	var dirtySchema, dirtyEpoch, reusedSchema, reusedEpoch, pollutedSchema, afterPollutedSchema string
	t.Run("dirty", func(t *testing.T) {
		pool, _ := pgtest.Fresh(t)
		if err := pool.QueryRow(ctx, `SELECT current_schema()`).Scan(&dirtySchema); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, `UPDATE outbox_stream SET floor = '99', prune_target = '42' RETURNING stream_epoch`).Scan(&dirtyEpoch); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `SELECT nextval('work_seq'), nextval('work_seq'), nextval('inbox_seq')`); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO outbox (envelope_id, business_line, session_id, kind, reason)
			VALUES ('env-recycle-1', 'bl', 's-recycle-1', 'session_deleted', 'service')`); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("reused", func(t *testing.T) {
		pool, _ := pgtest.Fresh(t)
		if err := pool.QueryRow(ctx, `SELECT current_schema()`).Scan(&reusedSchema); err != nil {
			t.Fatal(err)
		}
		var floor, pruneTarget string
		if err := pool.QueryRow(ctx, `SELECT stream_epoch, floor::text, prune_target::text FROM outbox_stream WHERE singleton`).Scan(&reusedEpoch, &floor, &pruneTarget); err != nil {
			t.Fatalf("recycled outbox_stream missing or invalid: %v", err)
		}
		if floor != "0" || pruneTarget != "0" || reusedEpoch == dirtyEpoch {
			t.Fatalf("recycled outbox_stream = (epoch=%s, floor=%s, prune=%s), dirty epoch=%s", reusedEpoch, floor, pruneTarget, dirtyEpoch)
		}
		var rows int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&rows); err != nil || rows != 0 {
			t.Fatalf("recycled outbox rows = %d, err = %v", rows, err)
		}
		var workSeq, inboxSeq, outboxSeq int64
		if err := pool.QueryRow(ctx, `SELECT nextval('work_seq'), nextval('inbox_seq'), nextval('outbox_id_seq')`).Scan(&workSeq, &inboxSeq, &outboxSeq); err != nil {
			t.Fatal(err)
		}
		if workSeq != 1 || inboxSeq != 1 || outboxSeq != 1 {
			t.Fatalf("recycled sequences = (work=%d, inbox=%d, outbox=%d), want (1, 1, 1)", workSeq, inboxSeq, outboxSeq)
		}
		if reusedSchema != dirtySchema {
			t.Logf("note: reused schema %s differs from dirty schema %s", reusedSchema, dirtySchema)
		}
	})
	t.Run("ddl_polluted", func(t *testing.T) {
		pool, _ := pgtest.Fresh(t)
		if err := pool.QueryRow(ctx, `SELECT current_schema()`).Scan(&pollutedSchema); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `CREATE TABLE extra_polluted (id int)`); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("after_polluted", func(t *testing.T) {
		pool, _ := pgtest.Fresh(t)
		if err := pool.QueryRow(ctx, `SELECT current_schema()`).Scan(&afterPollutedSchema); err != nil {
			t.Fatal(err)
		}
		if afterPollutedSchema == pollutedSchema {
			t.Fatalf("DDL-polluted schema %s was recycled", pollutedSchema)
		}
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass('extra_polluted') IS NOT NULL`).Scan(&exists); err != nil || exists {
			t.Fatalf("extra_polluted leaked (exists=%v, err=%v)", exists, err)
		}
	})
}

// TestDatabaseRecyclingResetsShardIdentity 验证 pgtest.FreshDatabase 回收干净数据库时会清空 public.shard_identity
// 并复用已预热的干净 schema，使下一个测试可重新绑定新分片号。
func TestDatabaseRecyclingResetsShardIdentity(t *testing.T) {
	ctx := context.Background()
	t.Run("shard0", func(t *testing.T) {
		pool, _ := pgtest.FreshDatabase(t)
		if err := pg.InitShardIdentity(ctx, pool, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO outbox (envelope_id, business_line, session_id, kind, reason)
			VALUES ('env-db-recycle-1', 'bl', 's-db-recycle-1', 'session_deleted', 'service')`); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("shard1", func(t *testing.T) {
		pool, _ := pgtest.FreshDatabase(t)
		if err := pg.InitShardIdentity(ctx, pool, 1); err != nil {
			t.Fatalf("InitShardIdentity(1) on recycled database failed: %v", err)
		}
		id, _, err := pg.DatabaseIdentity(ctx, pool)
		if err != nil || id.Shard != 1 {
			t.Fatalf("DatabaseIdentity = %+v, err = %v, want shard 1", id, err)
		}
		var rows int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&rows); err != nil || rows != 0 {
			t.Fatalf("recycled database outbox rows = %d, err = %v", rows, err)
		}
	})
}

func readCatalogStrings(ctx context.Context, pool *pgxpool.Pool, query string) ([]string, error) {
	rows, err := pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// TestUpgradeSlotGuards 用已发布的 0003 建库，确认未完成的交接会阻止升级，完成后归属仍然有效。
func TestUpgradeSlotGuards(t *testing.T) {
	ctx := t.Context()
	dsn := pgtest.DSN(t)
	admin, err := pg.Open(ctx, dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	var schema string
	if err := admin.QueryRow(ctx, "SELECT 't_upgrade_'||replace(gen_random_uuid()::text,'-','')").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Exec(context.WithoutCancel(ctx), "DROP SCHEMA "+schema+" CASCADE") }()
	pool, err := pg.Open(ctx, dsn, schema)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	old := fstest.MapFS{}
	for _, name := range []string{"0001_init.sql", "0002_perf_tuning.sql", "0003_slot_guards.sql"} {
		path := "migrations/" + name
		data, err := fs.ReadFile(pg.MigrationsFS(), path)
		if err != nil {
			t.Fatal(err)
		}
		old[path] = &fstest.MapFile{Data: data}
	}
	if err := pg.MigrateFS(ctx, pool, old); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE slot_guards SET phase='draining',target_shard=1,
        peer_id=gen_random_uuid(),move_id='00000000-0000-0000-0000-000000000001' WHERE slot IN (0,1)`); err != nil {
		t.Fatal(err)
	}
	if err := pg.Migrate(ctx, pool); err == nil || !strings.Contains(err.Error(), "incomplete slot transfer") {
		t.Fatalf("unexpected upgrade result: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE slot_guards SET phase='sealed' WHERE slot IN (0,1);
        UPDATE slot_guards SET phase='owned',target_shard=0,peer_id=gen_random_uuid(),move_id=gen_random_uuid() WHERE slot=2`); err != nil {
		t.Fatal(err)
	}
	if err := pg.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var sealed, owned, fresh int
	if err := pool.QueryRow(ctx, `SELECT
        count(*) FILTER (WHERE slot IN (0,1) AND bound AND generation=1 AND state='fenced' AND move_size=2
          AND move_id='00000000-0000-0000-0000-000000000001' AND target_shard=1),
        count(*) FILTER (WHERE slot=2 AND bound AND generation=1 AND state='' AND move_size=1),
        count(*) FILTER (WHERE NOT bound AND generation=0 AND state='' AND move_id IS NULL)
        FROM slot_fences`).Scan(&sealed, &owned, &fresh); err != nil || sealed != 2 || owned != 1 || fresh != 1021 {
		t.Fatalf("after upgrade sealed=%d owned=%d fresh=%d: %v", sealed, owned, fresh, err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events(session_id,seq,data) VALUES('ses_v1_000_000_a',1,'x')`); !pg.IsUnavailable(err) {
		t.Fatalf("source fence lost: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events(session_id,seq,data) VALUES('ses_v1_002_000_a',1,'x')`); err != nil {
		t.Fatal(err)
	}
}
