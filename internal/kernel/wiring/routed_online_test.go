package wiring_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

func TestRoutedOnline(t *testing.T) {
	ctx := t.Context()
	l := splitLocator(t)
	eu := userIn(l, 1)
	sid := keysIn(t, l, 0, eu)
	var calls int
	var selected int
	var attempt context.Context
	var failure error
	parts := map[int]wiring.Stores{0: wiring.MemoryShard(clock.Real{}, l), 1: wiring.MemoryShard(clock.Real{}, l)}
	s, err := wiring.Sharded(ctx, l, parts, wiring.ShardOptions{Available: func(c context.Context, id int) error {
		calls++
		selected, attempt = id, c
		return failure
	}})
	if err != nil {
		t.Fatal(err)
	}
	check := func(id int) {
		t.Helper()
		if calls != 1 || selected != id {
			t.Fatalf("选片 %d 次，命中 %d，预期 %d", calls, selected, id)
		}
		if _, ok := attempt.Deadline(); !ok || attempt.Err() != context.Canceled {
			t.Fatal("普通调用未设置期限或返回后未取消")
		}
		calls = 0
	}
	if _, err := s.Log.Append(ctx, lifecycle.SessionOnly(sid), 0, nil, &v2.Event{}); err != nil {
		t.Fatal(err)
	}
	check(0)
	if _, err := s.Index.LookupSession(ctx, sid); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatal(err)
	}
	check(1)
	if err := s.Tiers.Delete(ctx, "bl", eu); err != nil {
		t.Fatal(err)
	}
	check(1)
	if head, err := s.Log.Wait(ctx, sid, 0); err != nil || head != 1 || calls != 1 || selected != 0 || attempt != ctx {
		t.Fatalf("长等待未沿用调用方上下文: %d %v", head, err)
	}
	calls = 0
	failure = errors.New("不可用")
	if rows, version, err := s.Inbox.Pending(ctx, eu, "node"); rows != nil || version != 0 || !errors.Is(err, failure) {
		t.Fatalf("双返回值: %v %d %v", rows, version, err)
	}
	check(1)
	if tier, err := s.Tiers.Get(ctx, "bl", eu); tier != "" || !errors.Is(err, failure) {
		t.Fatalf("单返回值: %q %v", tier, err)
	}
	check(1)
	if err := s.Log.Delete(ctx, sid); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	check(0)
	failure = nil
	// 内存分片没有连接池，绑定任意非空池即可验证跨库拒绝发生在访问存储之前。
	if _, err := s.Log.Read(pg.WithTx(ctx, &pgxpool.Pool{}, nil), sid, 0, 1); err == nil || calls != 0 {
		t.Fatalf("错误事务被放行: %v", err)
	}
	if _, err := s.Deletions.Get(ctx, ""); !errors.Is(err, lifecycle.ErrNotFound) || calls != 0 {
		t.Fatal(err)
	}
	if _, err := s.Budgets.ReserveBatch(ctx, nil); !errors.Is(err, usage.ErrBudgetConflict) || calls != 0 {
		t.Fatal(err)
	}
}

// 路由内部共享装配结果，调用方后续替换输入或导出的接口字段不能改变路由。
func TestShardAssemblyIsIndependent(t *testing.T) {
	l := splitLocator(t)
	parts := map[int]wiring.Stores{0: wiring.MemoryShard(clock.Real{}, l), 1: wiring.MemoryShard(clock.Real{}, l)}
	routed, err := wiring.Sharded(t.Context(), l, parts, wiring.ShardOptions{})
	if err != nil {
		t.Fatal(err)
	}
	before := routed.Shards()
	for id := range parts {
		parts[id] = wiring.Stores{}
		before[id].Log = nil
	}
	after := routed.Shards()
	if len(after) != 2 || after[0].Log == nil || after[1].Log == nil || after[0].Log == after[1].Log {
		t.Fatal("分片装配被外部替换或多个分片共享了同一日志")
	}
	for i := range after {
		sid := keysIn(t, l, i, userIn(l, 1-i))
		if _, err := routed.Log.Append(t.Context(), lifecycle.SessionOnly(sid), 0, nil, &v2.Event{}); err != nil {
			t.Fatal(err)
		}
		for j, shard := range after {
			events, err := shard.Log.Read(t.Context(), sid, 0, 0)
			if err != nil || (i == j && len(events) != 1) || (i != j && len(events) != 0) {
				t.Fatalf("分片 %d 的日志落点 %d 条数 %d: %v", i, j, len(events), err)
			}
		}
	}
}
