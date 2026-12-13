package app_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/lifecycle"
	"yanshi/internal/pg"
	"yanshi/internal/usage"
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
	parts := map[int]app.Stores{0: app.MemoryShard(clock.Real{}, l), 1: app.MemoryShard(clock.Real{}, l)}
	s, err := app.Sharded(ctx, l, parts, app.ShardOptions{Available: func(c context.Context, id int) error {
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
	if _, err := s.Log.Append(ctx, sid, 0, nil, &v1.Event{}); err != nil {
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
