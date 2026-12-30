package sim

import (
	"context"
	"flag"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"

	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// 默认 6 个：每 3 个种子中有 1 个是不委托的长 Run，短种子每个只有一两轮调用工具，约一半的种子出现跨库委托。只跑 3 个
// 时覆盖检查要靠前两个种子碰巧委托到另一个库上，模拟的随机分布稍有变化就落空。
var shardSeeds = flag.Int("sim.shardseeds", 6, "单库、内存双分片与 PostgreSQL 双库差分种子数")

func simulationLocator(t *testing.T) shard.Locator {
	t.Helper()
	l, err := shard.ParseDeployment([]byte(`{"version":"sim-dual","table":{"shards":[0,1],"ranges":[{"first":0,"last":511,"shard":0},{"first":512,"last":1023,"shard":1}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestDeletedSummaryAndInputIndexInvariants(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1, 0))
	stores := wiring.Memory(clk)
	sid := "ses_v1_000_000_residue"
	const user = "u"
	if err := checkDeletedEffects(ctx, wiring.Stores{}, sid); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name  string
		write func() error
		clear func(context.Context, string) error
	}{
		{"model_streams", func() error {
			_, err := modelstream.Admit(ctx, stores.ModelStreams, modelstream.Key{Key: "stream", SessionID: sid, Generation: 1}, modelstream.Model, "gateway", time.Minute)
			return err
		}, stores.ModelStreams.DeleteSession},
		{"input_acceptances", func() error {
			return stores.InputAcceptances.IndexAppend(ctx, sid, 0, []*v2.Event{{}})
		}, stores.InputAcceptances.DeleteSession},
		{"interactions", func() error {
			return stores.Interactions.IndexAppend(ctx, sid, 0, []*v2.Event{{}})
		}, stores.Interactions.DeleteSession},
		{"summaries", func() error {
			return stores.Summaries.Record(ctx, summary.Checkpoint{SessionID: sid, SummaryID: "summary",
				FromSeq: 1, ThroughSeq: 1, SummaryRef: "artifact://summary"})
		}, stores.Summaries.DeleteSession},
		{"revocations", func() error {
			_, err := stores.Revocations.Revoke(ctx, revocation.Record{
				Key:       revocation.Key{BusinessLine: "bl", EndUser: user, Kind: "source", ID: "id"},
				SessionID: sid, MinValidEpoch: 1, RevokedAt: clk.Now(), UpdatedAt: clk.Now(),
			})
			return err
		}, func(ctx context.Context, sid string) error {
			return stores.Revocations.DeleteSessionForEndUser(ctx, user, sid)
		}},
		{"budgets", func() error {
			return stores.Budgets.InitBudget(ctx, "bl", user, "root", sid, map[string]int64{"calls": 1}, clk.Now())
		}, func(ctx context.Context, sid string) error {
			return stores.Budgets.DeleteSessionForEndUser(ctx, user, sid)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.write(); err != nil {
				t.Fatal(err)
			}
			w := &World{users: []string{user}}
			for _, err := range []error{checkDeletedEffects(ctx, stores, sid, user), w.checkDeletedShard(ctx, stores, sid, false)} {
				if err == nil || !strings.Contains(err.Error(), "retains "+tt.name) {
					t.Fatalf("deleted store residue not detected: %v", err)
				}
			}
			if err := tt.clear(ctx, sid); err != nil {
				t.Fatal(err)
			}
			if err := checkDeletedEffects(ctx, stores, sid, user); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// 第 93 号场景收尾时，最早需要核对的动作属于已删除的会话。
// 单分片和双分片必须在同一轮处理下一条动作。快速回归的种子范围也要覆盖这一交错。
func TestReconcileAfterDeletionAcrossShards(t *testing.T) {
	t.Parallel()
	runShardSeed(t, 93, nil)
}

// TestShardedMemoryMatchesSingle 不需要 PostgreSQL；现有单库 Fingerprint 路径与随机流保持原样。
func TestShardedMemoryMatchesSingle(t *testing.T) {
	t.Parallel()
	for seed := uint64(1); seed <= uint64(*shardSeeds); seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) { t.Parallel(); runShardSeed(t, seed, nil) })
	}
}

// 两个 database 独立拥有通知、迁移、序列与事务；schema 只用于同一 database 内的测试隔离。
func TestShardedPostgresMatchesMemory(t *testing.T) {
	t.Parallel()
	pgtest.DSN(t)
	dsns := []string{pgtest.Database(t), pgtest.Database(t)}
	var delegations, users, parked, promoted, completed atomic.Int64
	t.Cleanup(func() {
		t.Logf("cross-shard delegations=%d users=%d far parks=%d promotions=%d", delegations.Load(), users.Load(), parked.Load(), promoted.Load())
		if *shardSeeds >= 3 && completed.Load() == int64(*shardSeeds) && (delegations.Load() == 0 || users.Load() == 0 || parked.Load() == 0 || promoted.Load() == 0) {
			t.Error("cross-shard coverage is empty")
		}
	})
	for _, seed := range orderedPGSeeds(*shardSeeds) {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			t.Parallel()
			stats := runShardSeed(t, seed, dsns)
			delegations.Add(int64(stats.CrossShardDelegations))
			users.Add(int64(stats.CrossShardUserSessions))
			parked.Add(int64(stats.FarParks))
			promoted.Add(int64(stats.DuePromotions))
			completed.Add(1)
		})
	}
}

// 每个种子占两个 database 的连接；在 4 核开发库上限为 4 对并行（与单库 8 路合计约 12 路活跃 SQL），减少锁竞争。
var shardPGSlots = make(chan struct{}, 4)

func runShardSeed(t *testing.T, seed uint64, dsns []string) Stats {
	t.Helper()
	locator := simulationLocator(t)
	opts := Options{CompareShards: true, Seed: seed, Workers: 3, Sessions: 4, Ticks: 300,
		Faults: true, Redo: seed%2 == 0, Tiers: true, Schedules: seed%3 == 0, MaintainDues: true}
	if seed%3 == 0 {
		opts.LongRuns, opts.Ticks = true, 800
	}
	run := func(label string, opts Options) *World {
		w, err := New(opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Run(); err != nil {
			t.Fatalf("seed %d %s: %v", seed, label, err)
		}
		return w
	}
	single := run("single memory", opts)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	opts.NewStores = func(c clock.Clock) Stores {
		parts := map[int]wiring.Stores{0: wiring.MemoryShard(c, locator), 1: wiring.MemoryShard(c, locator)}
		stores, err := wiring.Sharded(ctx, locator, parts, wiring.ShardOptions{DeterministicQueues: true})
		if err != nil {
			t.Fatal(err)
		}
		return stores
	}
	dual := run("dual memory", opts)
	if single.Fingerprint() != dual.Fingerprint() {
		t.Fatalf("seed %d: single/dual memory diverged", seed)
	}
	if err := dual.countShardCoverage(locator); err != nil {
		t.Fatal(err)
	}
	if dual.Stats.ShardsWithSessions != 2 {
		t.Fatal("simulation did not use both shards")
	}
	t.Logf("shards=%d cross-delegations=%d cross-user-sessions=%d", dual.Stats.ShardsWithSessions, dual.Stats.CrossShardDelegations, dual.Stats.CrossShardUserSessions)
	if dsns == nil {
		return dual.Stats
	}
	shardPGSlots <- struct{}{}
	t.Cleanup(func() { <-shardPGSlots })
	p0, n0 := pgtest.FreshAt(t, dsns[0])
	p1, n1 := pgtest.FreshAt(t, dsns[1])
	// 后登记取消，使转发通知先于底层 Notifier/连接池停止。
	pgctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	var dues []*countedDues
	opts.NewStores = func(c clock.Clock) Stores {
		parts := map[int]wiring.Stores{0: pgwiring.PostgresShard(p0, n0, c, locator, 0), 1: pgwiring.PostgresShard(p1, n1, c, locator, 1)}
		for id := range 2 {
			part := parts[id]
			pool := p0
			if id == 1 {
				pool = p1
			}
			q := &countedDues{Queue: part.Queue.(*pgqueue.Queue).WithHorizon(time.Second), pool: pool}
			dues = append(dues, q)
			part.Queue = q
			parts[id] = part
		}
		stores, err := wiring.Sharded(pgctx, locator, parts, wiring.ShardOptions{DeterministicQueues: true})
		if err != nil {
			t.Fatal(err)
		}
		return stores
	}
	onPG := run("dual postgres", opts)
	if dual.Fingerprint() != onPG.Fingerprint() {
		t.Fatalf("seed %d: dual memory/postgres diverged", seed)
	}
	for _, q := range dues {
		dual.Stats.FarParks += q.parked
		dual.Stats.DuePromotions += q.promoted
	}
	// Event 指纹不含用量；跨库也核对原始幂等身份，匿名化不能新增第二笔。
	type identity struct {
		ID, Key, BusinessLine, EndUser string
		Cost                           int64
	}
	var expected, actual []identity
	for _, part := range dual.stores.Shards() {
		for _, e := range part.Usage.(*usage.Mem).Entries() {
			expected = append(expected, identity{e.ID, e.DedupKey(), e.BusinessLine, e.EndUser, e.Cost})
		}
	}
	for _, pool := range []*pgxpool.Pool{p0, p1} {
		rows, err := pool.Query(context.Background(), `SELECT id,idempotency_key,business_line,end_user,cost FROM usage_entries`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var e identity
			if err := rows.Scan(&e.ID, &e.Key, &e.BusinessLine, &e.EndUser, &e.Cost); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			actual = append(actual, e)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	sort.Slice(expected, func(i, j int) bool { return expected[i].ID < expected[j].ID })
	sort.Slice(actual, func(i, j int) bool { return actual[i].ID < actual[j].ID })
	if !reflect.DeepEqual(expected, actual) {
		t.Fatalf("seed %d: cross-shard usage identities differ", seed)
	}

	return dual.Stats
}

// 第 58 号场景在策略检查与执行失败之间删除会话。各后端都应直接停止执行。
func TestDisclosureDenialAfterDeletionAcrossShards(t *testing.T) {
	t.Parallel()
	runShardSeed(t, 58, nil)
}

// 注销与纯状态提案交错，单库和跨库必须在相同的逻辑事务边界接受故障注入。
func TestProposalDuringErasureAcrossShards(t *testing.T) {
	t.Parallel()
	runShardSeed(t, 56, nil)
}
