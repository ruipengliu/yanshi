package pg_test

import (
	"context"
	"slices"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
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
	plan, err := pg.LoadMigrations(pg.MigrationsFS())
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range plan {
		fsys[m.Name] = &fstest.MapFile{Data: []byte(m.SQL)}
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
	fsys["migrations/9003_bad.sql"] = &fstest.MapFile{Data: []byte("CREATE TABLE mig_u (id int);\nSELECT no_such_function();\n")}
	if err := pg.MigrateFS(ctx, pool, fsys); err == nil {
		t.Fatal("broken migration succeeded")
	}
	var exists bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('mig_u') IS NOT NULL`).Scan(&exists); err != nil || exists {
		t.Fatalf("partial migration left behind (exists %v, err %v)", exists, err)
	}
	if pending, _ := pg.PendingFS(ctx, pool, fsys); len(pending) != 1 {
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

// TestBaselineSlotFencesAndGuards 验证基线 0001_init.sql 预置了 1024 条 slot_fences 记录，
// 并正确执行 ” / 'draining'（禁止新建 seq=1 会话但允许收尾 seq>1） / 'fenced' 写围栏。
func TestBaselineSlotFencesAndGuards(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	var total, active int
	if err := pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE state='' AND generation=0 AND NOT bound) FROM slot_fences`).Scan(&total, &active); err != nil {
		t.Fatal(err)
	}
	if total != 1024 || active != 1024 {
		t.Fatalf("slot_fences baseline total=%d active=%d, want 1024/1024", total, active)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events(session_id,seq,data) VALUES('ses_v1_000_000_a',1,'x')`); err != nil {
		t.Fatal(err)
	}
	if err := pg.SetSlotFences(ctx, pool, []int{0}, shard.SlotDraining, 1); err != nil {
		t.Fatal(err)
	}
	// draining 允许在途会话提交 seq>1，但拒绝新建 seq=1 会话。
	if _, err := pool.Exec(ctx, `INSERT INTO events(session_id,seq,data) VALUES('ses_v1_000_000_a',2,'y')`); err != nil {
		t.Fatalf("in-flight seq=2 blocked during draining: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events(session_id,seq,data) VALUES('ses_v1_000_000_b',1,'z')`); !pg.IsUnavailable(err) {
		t.Fatalf("new session seq=1 allowed during draining: %v", err)
	}
	if err := pg.SetSlotFences(ctx, pool, []int{1}, shard.SlotFenced, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events(session_id,seq,data) VALUES('ses_v1_001_000_a',1,'x')`); !pg.IsUnavailable(err) {
		t.Fatalf("fenced slot allowed write: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events(session_id,seq,data) VALUES('ses_v1_002_000_a',1,'x')`); err != nil {
		t.Fatal(err)
	}
}

func TestMigrationHistoryRequiresKnownPrefix(t *testing.T) {
	for _, tc := range []struct {
		name      string
		statement string
	}{
		{"future", "INSERT INTO schema_migrations (version) VALUES (2147483647)"},
		{"gap", "DELETE FROM schema_migrations WHERE version=2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, _ := pgtest.Fresh(t)
			ctx := t.Context()
			if _, err := pool.Exec(ctx, tc.statement); err != nil {
				t.Fatal(err)
			}
			if _, err := pg.Pending(ctx, pool); err == nil {
				t.Error("startup accepted inconsistent migration history")
			}
			if err := pg.Migrate(ctx, pool); err == nil {
				t.Error("migration accepted inconsistent history")
			}
		})
	}
}

func TestMigrationPlanHasUniqueNumericOrder(t *testing.T) {
	pool, err := pg.Open(t.Context(), pgtest.Database(t), "")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	plan := fstest.MapFS{
		"migrations/10_insert.sql": {Data: []byte("INSERT INTO test_order VALUES (1)")},
		"migrations/2_table.sql":   {Data: []byte("CREATE TABLE test_order(id int)")},
	}
	pending, err := pg.PendingFS(t.Context(), pool, plan)
	if err != nil || !slices.Equal(pending, []string{"migrations/2_table.sql", "migrations/10_insert.sql"}) {
		t.Errorf("migration order=%v err=%v", pending, err)
	}
	plan["migrations/02_duplicate.sql"] = &fstest.MapFile{Data: []byte("CREATE TABLE duplicate(id int)")}
	if _, err := pg.PendingFS(t.Context(), pool, plan); err == nil {
		t.Error("readiness accepted duplicate version")
	}
	if err := pg.MigrateFS(t.Context(), pool, plan); err == nil {
		t.Error("migration silently skipped duplicate version")
	}
	var touched bool
	if err := pool.QueryRow(t.Context(), "SELECT to_regclass('schema_migrations') IS NOT NULL").Scan(&touched); err != nil || touched {
		t.Fatalf("invalid plan modified database, err=%v", err)
	}
	delete(plan, "migrations/02_duplicate.sql")
	if err := pg.MigrateFS(t.Context(), pool, plan); err != nil {
		t.Fatal(err)
	}
}

func TestExpandContractForwardCompatiblePending(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	base, err := pg.LoadMigrations(pg.MigrationsFS())
	if err != nil {
		t.Fatal(err)
	}
	maxBase := base[len(base)-1].Version

	oldFS := fstest.MapFS{}
	newFS := fstest.MapFS{}
	for _, m := range base {
		oldFS[m.Name] = &fstest.MapFile{Data: []byte(m.SQL)}
		newFS[m.Name] = &fstest.MapFile{Data: []byte(m.SQL)}
	}
	expandName := "migrations/0010_expand_rolling.sql"
	expandSQL := "-- yanshi:min-compatible-version=9\nCREATE TABLE expand_rolling_test (id int PRIMARY KEY);\n"
	newFS[expandName] = &fstest.MapFile{Data: []byte(expandSQL)}

	if err := pg.MigrateFS(ctx, pool, newFS); err != nil {
		t.Fatalf("MigrateFS(expand): %v", err)
	}
	// 1. 旧进程只读/就绪检查允许连续且声明兼容 <= maxBase 的 Expand 迁移。
	if pending, err := pg.PendingFS(ctx, pool, oldFS); err != nil || len(pending) != 0 {
		t.Fatalf("old binary PendingFS rejected forward-compatible expand migration (maxBase=%d): pending=%v err=%v", maxBase, pending, err)
	}
	// 2. 旧进程仍严格禁止对领先版本的数据库执行 Migrate。
	if err := pg.MigrateFS(ctx, pool, oldFS); err == nil {
		t.Fatal("old binary MigrateFS accepted newer schema")
	}

	// 3. 当后续应用 Contract 迁移（未声明或声明 min-compatible-version > maxBase）时，旧进程立即 Fail-Closed。
	contractName := "migrations/0011_contract_breaking.sql"
	contractSQL := "-- yanshi:min-compatible-version=10\nALTER TABLE expand_rolling_test ADD COLUMN tag text;\n"
	newFS[contractName] = &fstest.MapFile{Data: []byte(contractSQL)}
	if err := pg.MigrateFS(ctx, pool, newFS); err != nil {
		t.Fatalf("MigrateFS(contract): %v", err)
	}
	if _, err := pg.PendingFS(ctx, pool, oldFS); err == nil {
		t.Fatal("old binary PendingFS accepted breaking contract migration")
	}
	// 4. 新进程自身（含 0010 与 0011）仍通过校验。
	if pending, err := pg.PendingFS(ctx, pool, newFS); err != nil || len(pending) != 0 {
		t.Fatalf("new binary PendingFS = %v, %v", pending, err)
	}
}
