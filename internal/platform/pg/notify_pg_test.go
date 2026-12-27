package pg_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

// TestShardedChannelsListenOnDemand：分片的频道只在有订阅者时 LISTEN；监听循环阻塞在等待中时
// 新增的订阅同样生效；没有订阅者的分片上的通知不会送到本进程。
func TestShardedChannelsListenOnDemand(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := pg.NewNotifier(pool, nil).WithShards(8)
	done := make(chan struct{})
	go func() { n.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	// 三个分布在不同分片上的键。
	var keys []string
	used := map[string]bool{}
	for i := 0; len(keys) < 3; i++ {
		k := fmt.Sprintf("s%d", i)
		if ch := n.Channel(pg.TopicEvents, k); !used[ch] {
			used[ch] = true
			keys = append(keys, k)
		}
	}
	notify := func(key string, v int) {
		if _, err := pool.Exec(ctx, `SELECT pg_notify($1, $2)`, n.Channel(pg.TopicEvents, key), fmt.Sprintf("%s:%d", key, v)); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range keys[:2] {
		got := make(chan uint64, 1)
		go func() {
			v, _ := n.WaitAbove(ctx, pg.TopicEvents, key, 0, func(context.Context) (uint64, error) { return 0, nil })
			got <- v
		}()
		// LISTEN 是异步生效的：反复通知直到收到。
		deadline := time.After(5 * time.Second)
	wait:
		for {
			notify(key, 1)
			select {
			case v := <-got:
				if v != 1 {
					t.Fatalf("%s: got %d", key, v)
				}
				break wait
			case <-time.After(50 * time.Millisecond):
			case <-deadline:
				t.Fatalf("%s: notification never arrived", key)
			}
		}
		if v, ok := n.Latest(pg.TopicEvents, key); !ok || v != 1 {
			t.Fatalf("%s: latest = %d, %v", key, v, ok)
		}
	}
	// 第三个键所在的分片没有订阅者：本进程没有 LISTEN 它的频道。
	notify(keys[2], 7)
	notify(keys[0], 2) // 同一连接上的通知按序到达：收到它之后，上一条若会送达也已送达
	deadline := time.Now().Add(5 * time.Second)
	for v, _ := n.Latest(pg.TopicEvents, keys[0]); v != 2; v, _ = n.Latest(pg.TopicEvents, keys[0]) {
		if time.Now().After(deadline) {
			t.Fatal("notification on a listened channel never arrived")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if v, ok := n.Latest(pg.TopicEvents, keys[2]); ok {
		t.Fatalf("received %d on a channel without subscribers", v)
	}
}

// TestWaiterConvergesAfterListenerLoss：LISTEN 连接断开期间发出的通知丢失（末条漏发），等待者没有各自的轮询，
// 靠重连后的分批重查收敛。
func TestWaiterConvergesAfterListenerLoss(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := pg.NewNotifier(pool, nil)
	n.Heartbeat, n.HeartbeatTimeout = 100*time.Millisecond, 500*time.Millisecond
	done := make(chan struct{})
	go func() { n.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	var head atomic.Uint64
	got := make(chan uint64, 1)
	go func() {
		v, _ := n.WaitAbove(ctx, pg.TopicEvents, "s1", 0, func(context.Context) (uint64, error) { return head.Load(), nil })
		got <- v
	}()
	deadline := time.Now().Add(5 * time.Second)
	for n.Generation() == 0 || n.ListenerPID() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("notifier never connected")
		}
		time.Sleep(10 * time.Millisecond)
	}
	gen := n.Generation()
	time.Sleep(800 * time.Millisecond) // 若干次心跳：健康的连接不应被重建
	if g := n.Generation(); g != gen {
		t.Fatalf("healthy listener reconnected: generation %d → %d", gen, g)
	}
	if _, err := pool.Exec(ctx, `SELECT pg_terminate_backend($1)`, int32(n.ListenerPID())); err != nil {
		t.Fatal(err)
	}
	head.Store(1)
	if _, err := pool.Exec(ctx, `SELECT pg_notify($1, 's1:1')`, n.Channel(pg.TopicEvents, "s1")); err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-got:
		if v != 1 {
			t.Fatalf("got %d", v)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("waiter never converged after the listener was lost")
	}
	// 等待者可能先由校准收敛，重连随后完成：等它，而不是要求二者同时发生。
	for deadline := time.Now().Add(10 * time.Second); n.Generation() <= gen; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("generation %d did not advance past %d", n.Generation(), gen)
		}
	}
}

// 模拟发布事务失败。未发送的提示必须仍能重试，持续失败的进程不能继续报告就绪。
func TestRelayRecovery(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	wait := func(want bool) {
		t.Helper()
		for n.Ready() != want {
			select {
			case <-ctx.Done():
				t.Fatalf("notifier did not become ready=%v", want)
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	wait(true)
	ch, stop, ok := n.EnsureListening(ctx, pg.TopicWork, "recovery")
	if !ok {
		t.Fatal("subscription failed")
	}
	defer stop()
	select {
	case <-ch:
	default:
	}
	if _, err := pool.Exec(ctx, `
      CREATE FUNCTION reject_relay() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'delivery unavailable'; END $$;
      CREATE TRIGGER reject_relay BEFORE DELETE ON event_notifications FOR EACH ROW EXECUTE FUNCTION reject_relay()`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO event_notifications (channel,payload) VALUES ($1,'recovery')", n.Channel(pg.TopicWork, "recovery")); err != nil {
		t.Fatal(err)
	}
	wait(false)
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_notifications").Scan(&count); err != nil || count != 1 {
		t.Fatalf("lost pending notification: %d, %v", count, err)
	}
	select {
	case <-ch:
		t.Fatal("observed an aborted NOTIFY")
	default:
	}
	if _, err := pool.Exec(ctx, `
        DROP TRIGGER reject_relay ON event_notifications;
        DROP FUNCTION reject_relay()`); err != nil {
		t.Fatal(err)
	}
	wait(true)
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatal("committed notification not delivered")
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_notifications").Scan(&count); err != nil || count != 0 {
		t.Fatalf("notification not drained: %d, %v", count, err)
	}
}

// 已经 LISTEN 不能证明后台提示可以投递。首个批次被阻塞时不得放行流量。
func TestRelayReadinessRequiresSuccessfulProbe(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "LOCK TABLE event_notifications IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	n := pg.NewNotifier(pool, nil)
	done := make(chan struct{})
	go func() { defer close(done); n.Run(ctx) }()
	defer func() { cancel(); <-done }()
	for n.Generation() == 0 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if n.Generation() == 0 || n.Ready() {
		t.Fatalf("LISTEN generation=%d ready=%v before first probe", n.Generation(), n.Ready())
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for !n.Ready() && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if !n.Ready() {
		t.Fatal("did not become ready after first probe")
	}
}

// 固定一条监听、一条投递连接。投递没有换连接也不能永久沿用失效的分片证明。
func TestRelayRechecksLiveConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(pgtest.Database(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 2
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pg.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := pg.InitShardIdentity(ctx, pool, 7); err != nil {
		t.Fatal(err)
	}
	initial, _, err := pg.DatabaseIdentity(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	n := pg.NewNotifier(pool, nil).WithAuthority(pool, func(id pg.DatabaseID) bool {
		return id == initial
	})
	done := make(chan struct{})
	go func() { defer close(done); n.Run(ctx) }()
	defer func() { cancel(); <-done }()
	wait := func(want bool) {
		t.Helper()
		until := time.Now().Add(3 * time.Second)
		for n.Ready() != want && time.Now().Before(until) && ctx.Err() == nil {
			time.Sleep(10 * time.Millisecond)
		}
		if n.Ready() != want || ctx.Err() != nil {
			t.Fatalf("relay did not reach ready=%t", want)
		}
	}
	wait(true)
	listener := n.ListenerPID()
	if _, err := pool.Exec(ctx, `WITH changed AS (
		UPDATE public.shard_identity SET instance_id=gen_random_uuid() RETURNING singleton)
		INSERT INTO event_notifications(channel,payload) SELECT 'relay_test','pending' FROM changed`); err != nil {
		t.Fatal(err)
	}
	n.NoteCommitted(pg.TopicWork, "relay_test", 1)
	wait(false)
	var pending int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_notifications").Scan(&pending); err != nil || pending != 1 {
		t.Fatalf("unverified target consumed notification, pending=%d err=%v", pending, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE public.shard_identity SET instance_id=$1", initial.Instance); err != nil {
		t.Fatal(err)
	}
	wait(true)
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_notifications").Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("verified target did not recover pending work, pending=%d err=%v", pending, err)
	}
	if n.ListenerPID() != listener {
		t.Error("test unexpectedly replaced the listener")
	}
}
