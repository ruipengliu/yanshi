package wiring_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream/pgmodelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestRoutedStreamBatches(t *testing.T) {
	for _, db := range []string{"memory", "postgres"} {
		t.Run(db, func(t *testing.T) {
			ctx := t.Context()
			l := splitLocator(t)
			clk := clock.NewFake(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
			parts := map[int]wiring.Stores{}
			for i := range 2 {
				part := wiring.MemoryShard(clk, l)
				if db == "postgres" {
					pool, n := pgtest.FreshDatabase(t)
					part = pgwiring.PostgresShard(pool, n, clk, l, i)
					part.ModelStreams = pgmodelstream.Store{Pool: pool, Notifier: n, Clock: clk}
				}
				parts[i] = part
			}
			routed, err := wiring.Sharded(ctx, l, parts, wiring.ShardOptions{})
			if err != nil {
				t.Fatal(err)
			}
			s := routed.ModelStreams
			for i := range 2 {
				sid := keysIn(t, l, i, userIn(l, i))
				for j := range 4 {
					k := modelstream.Key{SessionID: sid, Key: fmt.Sprintf("k%d", j), Generation: 1}
					r, err := modelstream.Admit(ctx, s, k, modelstream.Model, "owner", time.Minute)
					if err != nil {
						t.Fatal(err)
					}
					if j >= 2 {
						if _, err := modelstream.Finish(ctx, s, r, modelstream.ProviderCompleted, &usage.Entry{ID: sid + k.Key}); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			clk.Advance(time.Minute)
			for _, limit := range []int{0, -1} {
				if rows, err := s.Due(ctx, limit); err != nil || len(rows) != 0 {
					t.Fatalf("非正上限 %d 返回 %d 条: %v", limit, len(rows), err)
				}
			}
			// 每类只允许一条，持续失败的回执不能挡住另一分片和到期租约。
			var previous string
			for range 2 {
				rows, err := s.Due(ctx, 1)
				if err != nil || len(rows) != 2 {
					t.Fatalf("每轮两类各一条，实际 %d 条: %v", len(rows), err)
				}
				if rows[0].Status != modelstream.Active || rows[1].Usage == nil || rows[0].SessionID == previous || rows[0].SessionID != rows[1].SessionID {
					t.Fatalf("分片轮转或独立限批异常: %+v", rows)
				}
				previous = rows[0].SessionID
			}
			// 两片都有积压时，每片都应获得处理名额。
			rows, err := s.Due(ctx, 2)
			if err != nil || len(rows) != 4 || rows[0].SessionID == rows[1].SessionID || rows[2].SessionID == rows[3].SessionID {
				t.Fatalf("同轮各分片未获处理机会: %+v, %v", rows, err)
			}
			for _, r := range rows[:2] {
				ok, err := modelstream.Expire(ctx, s, r, "janitor", "expired")
				if err != nil || !ok {
					t.Fatalf("接管失败: %v, %v", ok, err)
				}
			}
			rows, err = s.Due(ctx, 10)
			if err != nil || len(rows) != 6 {
				t.Fatalf("剩余租约和回执被遗漏: %d, %v", len(rows), err)
			}
			// 一片没有到期租约后，另一片的剩余租约仍须交付，两片的用量独立轮转。
			if ok, err := modelstream.Expire(ctx, s, rows[0], "janitor", "expired"); err != nil || !ok {
				t.Fatalf("接管失败: %v, %v", ok, err)
			}
			rows, err = s.Due(ctx, 2)
			if err != nil || len(rows) != 3 || rows[0].Status != modelstream.Active || rows[1].Usage == nil || rows[2].Usage == nil || rows[1].SessionID == rows[2].SessionID {
				t.Fatalf("积压不均时两类名额相互影响: %+v, %v", rows, err)
			}
		})
	}
}

func TestRoutedStreamDeadlines(t *testing.T) {
	ctx := t.Context()
	l := splitLocator(t)
	parts := map[int]wiring.Stores{0: wiring.MemoryShard(clock.Real{}, l), 1: wiring.MemoryShard(clock.Real{}, l)}
	var attempt context.Context
	routed, err := wiring.Sharded(ctx, l, parts, wiring.ShardOptions{Available: func(c context.Context, id int) error { attempt = c; return nil }})
	if err != nil {
		t.Fatal(err)
	}
	s := routed.ModelStreams
	k := modelstream.Key{SessionID: keysIn(t, l, 1, userIn(l, 0)), Key: "stream", Generation: 1}
	check := func(name string, err error) {
		t.Helper()
		if err != nil || attempt == nil || !errors.Is(attempt.Err(), context.Canceled) {
			t.Errorf("%s 未按分片期限执行并释放: %v", name, err)
		} else if _, ok := attempt.Deadline(); !ok {
			t.Errorf("%s 未设置期限", name)
		}
		attempt = nil
	}
	_, err = modelstream.Admit(ctx, s, k, modelstream.Model, "owner", time.Minute)
	check("Update", err)
	_, err = s.Get(ctx, k)
	check("Get", err)
	_, err = s.HasSession(ctx, k.SessionID)
	check("HasSession", err)
	_, unsubscribe := s.Subscribe(ctx, k.SessionID)
	defer unsubscribe()
	if attempt != ctx {
		t.Fatal("长订阅未沿用调用方上下文")
	}
	check("DeleteSession", s.DeleteSession(ctx, k.SessionID))
}
