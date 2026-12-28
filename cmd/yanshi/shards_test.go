package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func writeShardConfig(t *testing.T, first, second string) string {
	t.Helper()
	cfg := wiring.ShardConfig{
		Version:   "test-new-cell",
		Table:     shard.Config{Shards: []int{0, 1}, Ranges: []shard.Range{{First: 0, Last: 511, Shard: 0}, {First: 512, Last: 1023, Shard: 1}}},
		Databases: []wiring.ShardDatabase{{ID: 0, SQLDSN: first, DirectDSN: first}, {ID: 1, SQLDSN: second, DirectDSN: second}},
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "shards.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestOpenShardsMigrationsAndIdentity(t *testing.T) {
	first, second := pgtest.Database(t), pgtest.Database(t)
	path := writeShardConfig(t, first, second)
	ctx := context.Background()
	logger := slog.New(slog.DiscardHandler)
	if _, close, err := openShards(ctx, path, 1, false, clock.Real{}, logger); err == nil {
		close()
		t.Fatal("unmigrated shards accepted")
	}
	if err := migrateShards(ctx, path); err != nil {
		t.Fatal(err)
	}
	st, close, err := openShards(ctx, path, 1, false, clock.Real{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer close()
	if len(st.shardConnections) != 2 || st.getRoutingDigest() == "" {
		t.Fatal("missing shard connections or identity")
	}
	if err := (&readiness{st: st}).check(ctx); err != nil {
		t.Fatal(err)
	}
	// 连接字符串不同也必须拒绝同一个 database。
	alias := withTestDSNParam(t, first, "application_name", "same-database-alias")
	path = writeShardConfig(t, first, alias)
	if _, close, err := openShards(ctx, path, 1, false, clock.Real{}, logger); err == nil {
		close()
		t.Fatal("same physical database assembled twice")
	}
}

// 逐角色的可服务规则不把两片简单 AND；控制库断开也不关闭无依赖的健康流量。
func TestPartialShardReadiness(t *testing.T) {
	first, second := pgtest.Database(t), pgtest.Database(t)
	path := writeShardConfig(t, first, second)
	ctx := context.Background()
	if err := migrateShards(ctx, path); err != nil {
		t.Fatal(err)
	}
	st, closeAll, err := openShards(ctx, path, 1, false, clock.Real{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()
	st.shardConnections[0].pool.Close()
	for _, role := range []string{"gateway", "worker", "sandbox", "janitor"} {
		r := &readiness{st: st, roles: map[string]bool{role: true}}
		rows, ready := r.shardReport(ctx)
		if !ready || len(rows) != 2 || rows[0].SQL || !rows[1].SQL {
			t.Fatalf("role %s lost healthy shard: %+v", role, rows)
		}
	}
}

func TestShardIdentityRejectsSwappedDSNs(t *testing.T) {
	first, second := pgtest.Database(t), pgtest.Database(t)
	ctx := context.Background()
	if err := migrateShards(ctx, writeShardConfig(t, first, second)); err != nil {
		t.Fatal(err)
	}
	if _, closeAll, err := openShards(ctx, writeShardConfig(t, second, first), 1, false, clock.Real{}, slog.New(slog.DiscardHandler)); err == nil {
		closeAll()
		t.Fatal("swapped shard identities accepted")
	}
	if err := migrateShards(ctx, writeShardConfig(t, second, first)); err == nil {
		t.Fatal("migration rebound an existing identity")
	}
}

func TestShardColdStartWithUnavailablePeer(t *testing.T) {
	first, second := pgtest.Database(t), pgtest.Database(t)
	ctx := context.Background()
	if err := migrateShards(ctx, writeShardConfig(t, first, second)); err != nil {
		t.Fatal(err)
	}
	path := writeShardConfig(t, first, "postgres://unused@127.0.0.1:1/unavailable?sslmode=disable&connect_timeout=1")
	st, closeAll, err := openShards(ctx, path, 1, false, clock.Real{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()
	rows, ready := (&readiness{st: st, roles: map[string]bool{"gateway": true}}).shardReport(ctx)
	if !ready || len(rows) != 2 || rows[1].SQL {
		t.Fatalf("cold start lost healthy shard: %+v", rows)
	}
}

func TestShardPoolMetricsReassembly(t *testing.T) {
	path := writeShardConfig(t, pgtest.Database(t), pgtest.Database(t))
	ctx := context.Background()
	if err := migrateShards(ctx, path); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		func() {
			st, closeAll, err := openShards(ctx, path, 1, false, clock.Real{}, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			defer closeAll()
			var want int32
			for _, part := range st.shardConnections {
				want += part.pool.Stat().MaxConns()
			}
			families, err := metrics.Registry.Gather()
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, family := range families {
				if family.GetName() != "yanshi_db_pool_max_conns" {
					continue
				}
				found = true
				if len(family.Metric) != 1 || len(family.Metric[0].Label) != 0 || family.Metric[0].GetGauge().GetValue() != float64(want) {
					t.Fatalf("shard pools not aggregated once: %v", family)
				}
			}
			if !found {
				t.Fatal("missing shard pool metrics")
			}
		}()
	}
}

func TestShardProbeWaitRespectsCancellation(t *testing.T) {
	p := &shardConnection{id: 7}
	p.latest.Store(&shardSnapshot{status: shardStatus{Shard: 7, SQL: true, Migrations: true, Identity: true}})
	if !p.available(t.Context()) {
		t.Fatal("available did not reuse cached healthy status")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got := p.probe(ctx); got.Shard != 7 || got.SQL || got.Identity {
		t.Fatalf("cancelled probe reused cached result: %+v", got)
	}
}

func TestShardSymlinkAtomicReload(t *testing.T) {
	first, second := pgtest.Database(t), pgtest.Database(t)
	ctx := context.Background()
	dir := t.TempDir()
	v1Dir := filepath.Join(dir, "..v1")
	v2Dir := filepath.Join(dir, "..v2")
	if err := os.MkdirAll(v1Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(v2Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	write := func(p, ver string) {
		cfg := wiring.ShardConfig{
			Version:   ver,
			Table:     shard.Config{Shards: []int{0, 1}, Ranges: []shard.Range{{First: 0, Last: 511, Shard: 0}, {First: 512, Last: 1023, Shard: 1}}},
			Databases: []wiring.ShardDatabase{{ID: 0, SQLDSN: first, DirectDSN: first}, {ID: 1, SQLDSN: second, DirectDSN: second}},
		}
		b, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(v1Dir, "shards.json"), "v1")
	write(filepath.Join(v2Dir, "shards.json"), "v2")
	if err := migrateShards(ctx, filepath.Join(v1Dir, "shards.json")); err != nil {
		t.Fatal(err)
	}
	dataLink := filepath.Join(dir, "..data")
	if err := os.Symlink(v1Dir, dataLink); err != nil {
		t.Fatal(err)
	}
	cfgLink := filepath.Join(dir, "shards.json")
	if err := os.Symlink(filepath.Join("..data", "shards.json"), cfgLink); err != nil {
		t.Fatal(err)
	}
	oldInterval := shardWatchInterval
	shardWatchInterval = 20 * time.Millisecond
	defer func() { shardWatchInterval = oldInterval }()

	st, closeAll, err := openShards(ctx, cfgLink, 1, false, clock.Real{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()
	initial := st.getRoutingDigest()

	// 验证逐分片连接池指标已导出。
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	hasShardMetric := false
	for _, f := range families {
		if f.GetName() == "yanshi_db_shard_pool_max_conns" && len(f.Metric) == 2 {
			hasShardMetric = true
		}
	}
	if !hasShardMetric {
		t.Fatal("expected yanshi_db_shard_pool_max_conns for 2 shards")
	}

	// 原子切换 ..data 软链（无 SIGHUP），轮询器须自动加载新版本。
	tmpLink := filepath.Join(dir, "..data_tmp")
	if err := os.Symlink(v2Dir, tmpLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpLink, dataLink); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if st.getRoutingDigest() != initial {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("symlink atomic swap did not trigger shard config reload")
}

func TestStorageChecksNotifierBeforeMigration(t *testing.T) {
	db, other := pgtest.Database(t), pgtest.Database(t)
	limit := func(dsn string) string { return withTestDSNParam(t, dsn, "pool_max_conns", "1") }
	for _, tc := range []struct {
		name, sql, direct string
		ok                bool
	}{
		{"listen_starves_writes", limit(db), "", false},
		{"different_primary", db, other, false},
		{"same_primary", limit(db), db, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			_, stop, err := openStorage(ctx, "postgres", tc.sql, tc.direct, 1, true, clock.Real{}, nil)
			if err == nil {
				stop()
			}
			if (err == nil) != tc.ok {
				t.Fatalf("storage readiness mismatch, accepted=%v", err == nil)
			}
		})
	}
}

func TestShardMigrationRejectsMismatchedDirectBeforeWrites(t *testing.T) {
	first, second, other := pgtest.Database(t), pgtest.Database(t), pgtest.Database(t)
	path := writeShardConfig(t, first, second)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var cfg wiring.ShardConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Databases[1].DirectDSN = other
	data, err = json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := migrateShards(t.Context(), path); err == nil {
		t.Fatal("accepted unrelated direct database for migration")
	}
	for _, dsn := range []string{first, second, other} {
		pool, err := pg.OpenShard(t.Context(), dsn, true)
		if err != nil {
			t.Fatal(err)
		}
		var touched bool
		err = pool.QueryRow(t.Context(), "SELECT to_regclass('schema_migrations') IS NOT NULL").Scan(&touched)
		pool.Close()
		if err != nil || touched {
			t.Fatalf("migration before verifying all database pairs: touched=%v err=%v", touched, err)
		}
	}
}

func TestShardMigrationChecksAssignedIDsBeforeAnyDDL(t *testing.T) {
	ctx := t.Context()
	first, second, fresh := pgtest.Database(t), pgtest.Database(t), pgtest.Database(t)
	if err := migrateShards(ctx, writeShardConfig(t, first, second)); err != nil {
		t.Fatal(err)
	}
	// 最后一对 SQL 与直连彼此匹配，但数据库已经属于分片 0。
	if err := migrateShards(ctx, writeShardConfig(t, fresh, first)); err == nil {
		t.Fatal("reassigned an initialized database")
	}
	pool, err := pg.OpenShard(ctx, fresh, true)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var changed bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('schema_migrations') IS NOT NULL").Scan(&changed); err != nil || changed {
		t.Fatalf("first database migrated despite misassigned peer, changed=%v err=%v", changed, err)
	}
}

func TestShardColdStartCannotDrainUnverifiedDatabase(t *testing.T) {
	ctx := t.Context()
	first, second := pgtest.Database(t), pgtest.Database(t)
	if err := migrateShards(ctx, writeShardConfig(t, first, second)); err != nil {
		t.Fatal(err)
	}
	pool, err := pg.OpenShard(ctx, second, true)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `INSERT INTO event_notifications(channel,payload) VALUES ('verification_probe','test')`); err != nil {
		t.Fatal(err)
	}
	path := writeShardConfig(t, first, second)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var cfg wiring.ShardConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Databases[1].SQLDSN = "postgres://unused@127.0.0.1:1/unavailable?sslmode=disable&connect_timeout=1"
	raw, err = json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	st, closeAll, err := openShards(ctx, path, 1, false, clock.Real{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()
	// 未证实与 SQL 指向同一主库时，进程不能在直连目标消费批量通知。
	observe := time.NewTimer(300 * time.Millisecond)
	defer observe.Stop()
	ticks := time.NewTicker(15 * time.Millisecond)
	defer ticks.Stop()
	for {
		var n int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_notifications WHERE channel='verification_probe'").Scan(&n); err != nil || n != 1 {
			t.Fatalf("drained unverified notification, pending=%d err=%v", n, err)
		}
		if st.shardConnections[1].notifier.Ready() {
			t.Fatal("notifier ready without a matching SQL authority")
		}
		select {
		case <-observe.C:
			return
		case <-ticks.C:
		}
	}
}

func TestShardAliasesRejectedBeforeDDL(t *testing.T) {
	ctx := t.Context()
	first := pgtest.Database(t)
	alias, err := url.Parse(first)
	if err != nil {
		t.Fatal(err)
	}
	q := alias.Query()
	q.Set("application_name", "second_alias")
	alias.RawQuery = q.Encode()
	if err := migrateShards(ctx, writeShardConfig(t, first, alias.String())); err == nil {
		t.Fatal("aliases accepted as distinct databases")
	}
	pool, err := pg.OpenShard(ctx, first, true)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var changed bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('schema_migrations') IS NOT NULL").Scan(&changed); err != nil || changed {
		t.Fatalf("migration changed an unassigned database with aliases, changed=%v err=%v", changed, err)
	}
}

func TestNotifierRevalidatesIdentityAfterDisconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	first, second := pgtest.Database(t), pgtest.Database(t)
	st, closeAll, err := openShards(ctx, writeShardConfig(t, first, second), 1, true, clock.Real{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()
	part := st.shardConnections[1]
	n := part.notifier
	wait := func(ready bool) {
		t.Helper()
		for n.Ready() != ready && ctx.Err() == nil {
			time.Sleep(10 * time.Millisecond)
		}
		if n.Ready() != ready {
			t.Fatalf("want notifier ready=%v", ready)
		}
	}
	wait(true)
	var original string
	if err := part.pool.QueryRow(ctx, "SELECT instance_id::text FROM public.shard_identity").Scan(&original); err != nil {
		t.Fatal(err)
	}
	if _, err := part.pool.Exec(ctx, "UPDATE public.shard_identity SET instance_id=gen_random_uuid()"); err != nil {
		t.Fatal(err)
	}
	if _, err := part.pool.Exec(ctx, "SELECT pg_terminate_backend($1)", n.ListenerPID()); err != nil {
		t.Fatal(err)
	}
	wait(false)
	if _, err := part.pool.Exec(ctx, `INSERT INTO event_notifications(channel,payload) VALUES ('verification_probe','test')`); err != nil {
		t.Fatal(err)
	}
	// 等待至少一次重连尝试。错误的新身份既不能就绪，也不能让后台投递继续消费。
	until := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(until) {
		if n.Ready() {
			t.Fatal("reconnected to unverified shard")
		}
		time.Sleep(10 * time.Millisecond)
	}
	var pending int
	query := "SELECT count(*) FROM event_notifications WHERE channel='verification_probe'"
	if err := part.pool.QueryRow(ctx, query).Scan(&pending); err != nil || pending != 1 {
		t.Fatalf("unexpected relay on changed identity pending=%d err=%v", pending, err)
	}
	if _, err := part.pool.Exec(ctx, "UPDATE public.shard_identity SET instance_id=$1", original); err != nil {
		t.Fatal(err)
	}
	wait(true)
	if err := part.pool.QueryRow(ctx, query).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("relay did not resume after identity restored pending=%d err=%v", pending, err)
	}
}

func withTestDSNParam(t *testing.T, dsn, key, value string) string {
	t.Helper()
	if !strings.HasPrefix(dsn, "postgres://") && !strings.HasPrefix(dsn, "postgresql://") {
		return dsn + " " + key + "=" + value
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	values := u.Query()
	values.Set(key, value)
	u.RawQuery = values.Encode()
	return u.String()
}

func TestShardWriterRejectsNonDurableConnection(t *testing.T) {
	dsn := withTestDSNParam(t, pgtest.Database(t), "synchronous_commit", "off")
	ctx := t.Context()
	for _, direct := range []bool{false, true} {
		pool, err := pg.OpenShard(ctx, dsn, direct)
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.Ping(ctx); err == nil {
			t.Errorf("shard writer returned a non-durable connection direct=%v", direct)
		}
		pool.Close()
	}
}
