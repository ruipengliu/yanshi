package sim

import (
	"context"
	"flag"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

var pgSeeds = flag.Int("sim.pgseeds", 15, "number of seeds to simulate on PostgreSQL")

// pgSlots 限制同时连接 PostgreSQL 的种子数。每个种子有自己的 schema、连接池与 Notifier，实测并发时每个种子约占
// 4 条连接；开发数据库的 max_connections 为 300（docker-compose.yml），由各 worktree 与双库差分测试共用。
// 在 4 核开发库上限制为 8 路单库并行（另与双库 4 路共约 12 路活跃 SQL），减少锁竞争并避免占满测试进程并发槽位。
var pgSlots = make(chan struct{}, 8)

// orderedPGSeeds 将 800 步长 Run 种子（s%3 == 0）排在前面优先获取槽位，避免尾种子拖长整体墙钟耗时。
func orderedPGSeeds(n int) []uint64 {
	out := make([]uint64, 0, max(n, 0))
	for s := uint64(1); s <= uint64(n); s++ {
		if s%3 == 0 {
			out = append(out, s)
		}
	}
	for s := uint64(1); s <= uint64(n); s++ {
		if s%3 != 0 {
			out = append(out, s)
		}
	}
	return out
}

// TestPostgresMatchesMemory 是差分测试：同一种子在 PostgreSQL 与内存实现上必须产生逐字节相同的日志，
// 从而证明两套存储实现语义等价，内存模拟的全部结论同样适用于 PostgreSQL。
func TestPostgresMatchesMemory(t *testing.T) {
	// 顶层并行（make sim 的耗时）：PG 差分主要在等数据库往返，内存模拟主要用 CPU，二者重叠运行，总耗时接近较长的一方。
	t.Parallel()
	pgtest.DSN(t)
	var parked, promoted, completed atomic.Int64
	t.Cleanup(func() {
		t.Logf("far parks=%d promotions=%d", parked.Load(), promoted.Load())
		if *pgSeeds >= 3 && completed.Load() == int64(*pgSeeds) && (parked.Load() == 0 || promoted.Load() == 0) {
			t.Error("postgres simulation did not cover far parking and promotion")
		}
	})
	for _, s := range orderedPGSeeds(*pgSeeds) {
		// 每个种子一个并行的子测试，使其数据库 schema 与连接池在子测试结束时即释放。
		t.Run(fmt.Sprintf("seed%d", s), func(t *testing.T) {
			t.Parallel()
			p, m := diffSeed(t, s)
			parked.Add(int64(p))
			promoted.Add(int64(m))
			completed.Add(1)
		})
	}
}

func diffSeed(t *testing.T, s uint64) (int, int) {
	opts := Options{Redo: s%2 == 0, Tiers: true, MaintainDues: true, Schedules: s%3 == 0, KeyedCreates: true, Seed: s, Workers: 3, Sessions: 3, Ticks: 300, Faults: true}
	if s%3 == 0 { // 部分种子跑长 Run，覆盖压缩事件在 PostgreSQL 上的往返
		opts.LongRuns, opts.Sessions, opts.Ticks = true, 2, 800
	}
	mem, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := mem.Run(); err != nil {
		t.Fatalf("seed %d (memory): %v", s, err)
	}
	mem.CollectStats()
	if mem.Stats.Executions == 0 {
		t.Fatalf("seed %d: simulation did nothing", s)
	}

	// 内存一侧不占连接，不受限；先登记释放，使其在 Fresh 关闭连接池之后执行（Cleanup 后进先出）。
	pgSlots <- struct{}{}
	t.Cleanup(func() { <-pgSlots })
	pool, notifier := pgtest.Fresh(t)
	var dues *countedDues
	opts.NewStores = func(c clock.Clock) Stores {
		s := pgwiring.Postgres(pool, notifier, c)
		dues = &countedDues{Queue: s.Queue.(*pgqueue.Queue).WithHorizon(time.Second), pool: pool}
		s.Queue = dues
		return s
	}
	onPG, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := onPG.Run(); err != nil {
		t.Fatalf("seed %d (postgres): %v", s, err)
	}
	if mem.Fingerprint() != onPG.Fingerprint() {
		t.Fatalf("seed %d: postgres and memory runs diverged\nreproduce: go test ./internal/sim -run 'TestPostgresMatchesMemory/seed%d$' -sim.pgseeds=%d", s, s, s)
	}
	// 用量不在 Event 日志中；直接比持久身份，覆盖匿名行仍保留历史幂等键的情况。
	type usageIdentity struct {
		ID, Key, BusinessLine, EndUser string
		Cost                           int64
	}
	var expected, actual []usageIdentity
	for _, e := range mem.stores.Usage.(*usage.Mem).Entries() {
		expected = append(expected, usageIdentity{e.ID, e.DedupKey(), e.BusinessLine, e.EndUser, e.Cost})
	}
	rows, err := pool.Query(context.Background(), `SELECT id, idempotency_key, business_line, end_user, cost FROM usage_entries ORDER BY id COLLATE "C"`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var e usageIdentity
		if err := rows.Scan(&e.ID, &e.Key, &e.BusinessLine, &e.EndUser, &e.Cost); err != nil {
			t.Fatal(err)
		}
		actual = append(actual, e)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(expected, actual) {
		t.Fatalf("seed %d: persisted usage identities differ", s)
	}
	onPG.Stats.FarParks, onPG.Stats.DuePromotions = dues.parked, dues.promoted
	return dues.parked, dues.promoted
}

// 计数包装只用于 PG 种子；普通内存覆盖检查不能要求不存在的搬移路径。
type countedDues struct {
	*pgqueue.Queue
	pool             *pgxpool.Pool
	parked, promoted int
}

func (q *countedDues) Park(ctx context.Context, l *workqueue.Lease, until time.Time) error {
	err := q.Queue.Park(ctx, l, until)
	if err == nil && until.After(q.Now().Add(q.Horizon())) {
		// dirty 的项会立即可认领，不能算作远期停放。
		var has bool
		if e := q.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM work_dues WHERE session_id = $1)`, l.SessionID).Scan(&has); e != nil {
			return e
		}
		if has {
			q.parked++
		}
	}
	return err
}

func (q *countedDues) Promote(ctx context.Context, before time.Time, limit int) (int, error) {
	n, err := q.Queue.Promote(ctx, before, limit)
	q.promoted += n
	return n, err
}
