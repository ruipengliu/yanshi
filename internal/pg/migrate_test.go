package pg_test

import (
	"context"
	"slices"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"yanshi/internal/pg"
	"yanshi/internal/pg/pgtest"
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

func readCatalogStrings(ctx context.Context, pool *pgxpool.Pool, query string) ([]string, error) {
	rows, err := pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
