package pg

import (
	"io/fs"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var (
	createTableRE = regexp.MustCompile(`(?is)CREATE TABLE (?:IF NOT EXISTS )?(?:public\.)?(\w+)\s*\((.*?)\);`)
	dropTableRE   = regexp.MustCompile(`(?i)DROP TABLE (?:IF EXISTS )?(?:public\.)?(\w+)\s*;`)
	addColumnRE   = regexp.MustCompile(`(?i)ALTER TABLE (\w+) ADD COLUMN (\w+)`)
	likeRE        = regexp.MustCompile(`(?i)^\s*LIKE (\w+)`)
)

// tableColumns 从迁移中解析出每张表的列名（含 ALTER TABLE ... ADD COLUMN 与 LIKE 复制的列）。
func tableColumns(t *testing.T) map[string]map[string]bool {
	t.Helper()
	fsys := MigrationsFS()
	files, err := fs.Glob(fsys, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	for _, f := range files {
		b, err := fs.ReadFile(fsys, f)
		if err != nil {
			t.Fatal(err)
		}
		all.Write(b)
		all.WriteByte('\n')
	}
	sql := all.String()
	cols := map[string]map[string]bool{}
	for _, m := range createTableRE.FindAllStringSubmatch(sql, -1) {
		name, body := strings.ToLower(m[1]), m[2]
		cols[name] = map[string]bool{}
		if l := likeRE.FindStringSubmatch(body); l != nil {
			for c := range cols[strings.ToLower(l[1])] {
				cols[name][c] = true
			}
			continue
		}
		for _, line := range strings.Split(body, "\n") {
			if f := strings.Fields(strings.TrimSpace(line)); len(f) > 0 {
				cols[name][strings.ToLower(f[0])] = true
			}
		}
	}
	for _, m := range addColumnRE.FindAllStringSubmatch(sql, -1) {
		cols[strings.ToLower(m[1])][strings.ToLower(m[2])] = true
	}
	for _, m := range dropTableRE.FindAllStringSubmatch(sql, -1) {
		delete(cols, strings.ToLower(m[1]))
	}
	return cols
}

// TestEveryTableHasShardKey：迁移中的每张表都在 Tables 中登记了分片键，且键所在的列存在。
func TestEveryTableHasShardKey(t *testing.T) {
	cols := tableColumns(t)
	if len(cols) == 0 {
		t.Fatal("no tables parsed from migrations")
	}
	for name, c := range cols {
		k, ok := Tables[name]
		if !ok {
			t.Errorf("table %s has no shard key: register it in pg.Tables", name)
			continue
		}
		if len(k.Gaps) != 0 {
			t.Errorf("table %s still has online shard key gaps: %v", name, k.Gaps)
		}
		switch k.Class {
		case BySession, ByEndUser:
			if !c[k.Column] {
				t.Errorf("table %s: shard key column %q not found", name, k.Column)
			}
		case Global:
			if k.Column != "" {
				t.Errorf("table %s: a global table has no shard key column", name)
			}
		default:
			t.Errorf("table %s: unknown key class %q", name, k.Class)
		}
	}
	for name := range Tables {
		if cols[name] == nil {
			t.Errorf("pg.Tables lists %s, which no migration creates", name)
		}
	}
}

func TestKernelMigrationsExcludeVectorAndMemory(t *testing.T) {
	kfs := MigrationsFS()
	files, err := fs.Glob(kfs, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"migrations/0001_init.sql",
		"migrations/0002_receipt_metadata.sql",
		"migrations/0003_session_barrier.sql",
		"migrations/0004_queue_fences.sql",
		"migrations/0005_event_notifications.sql",
		"migrations/0006_creation_replays.sql",
		"migrations/0007_user_read_fences.sql",
		"migrations/0008_slot_guard_advisory.sql",
		"migrations/0009_expand_contract_migrations.sql",
	}
	if !slices.Equal(files, want) {
		t.Fatalf("expected kernel migrations %v, got %v", want, files)
	}
	hasDataGrants := false
	for _, f := range files {
		b, err := fs.ReadFile(kfs, f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		lower := strings.ToLower(string(b))
		if strings.Contains(lower, "create extension") && strings.Contains(lower, "vector") {
			t.Errorf("kernel migration %s must not require vector extension", f)
		}
		if strings.Contains(lower, "create table memories") || strings.Contains(lower, "create table memory_") {
			t.Errorf("kernel migration %s must not create legacy memory tables", f)
		}
		if strings.Contains(lower, "create table data_grants") {
			hasDataGrants = true
		}
	}
	if !hasDataGrants {
		t.Fatal("kernel migrations must include data_grants table")
	}
}
