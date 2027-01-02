package pglifecycle_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// sid 把测试用的短名变成带版本的 Session ID；共同前缀保持短名之间的字典序。
func sid(tok string) string { return "ses_v1_000_000_" + tok }

func sids(toks ...string) []string {
	out := make([]string, len(toks))
	for i, tok := range toks {
		out[i] = sid(tok)
	}
	return out
}

func runIndexConformance(t *testing.T, newIndex func(t *testing.T) lifecycle.Index) {
	t.Run("EndUserKeys", func(t *testing.T) { indexEndUserKeys(t, newIndex(t)) })
	t.Run("ConcurrentBinding", func(t *testing.T) { indexConcurrentBinding(t, newIndex(t)) })
	t.Run("StableRecovery", func(t *testing.T) { runStableIndex(t, newIndex(t)) })
	ctx := context.Background()
	put := func(t *testing.T, x lifecycle.Index, id, bl, eu string, at time.Time) {
		t.Helper()
		if _, err := x.Put(ctx, &lifecycle.Session{ID: sid(id), BusinessLine: bl, EndUser: eu, TargetID: "a", CreatedAt: at, LastInputAt: at}); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("ScheduleIdleExemption", func(t *testing.T) {
		x := newIndex(t)
		for _, id := range []string{"a", "b", "c"} {
			put(t, x, id, "bl", "u", t0)
		}
		put(t, x, "other", "other", "u", t0)
		for _, id := range []string{"a", "b", "other"} {
			if err := x.SetNextDue(ctx, "u", sid(id), t0.Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
		}
		row, err := x.Get(ctx, "u", sid("a"))
		if err != nil || !row.NextDue.Equal(t0.Add(time.Hour)) {
			t.Fatalf("next due %v %v", row, err)
		}
		page, next, err := x.List(ctx, storage.SessionListQuery{BusinessLine: "bl", Limit: 10})
		if err != nil || next != "" || len(page) != 3 {
			t.Fatalf("list %v %q %v", page, next, err)
		}
		for _, row := range page {
			if row.ID != sid("c") && row.NextDue.IsZero() {
				t.Fatal("list lost next due")
			}
		}
		idle, err := x.IdleBefore(ctx, "bl", lifecycle.TargetFilter{}, t0.Add(2*time.Hour), "", 10)
		if err != nil || !slices.Equal(idle, sids("c")) {
			t.Fatalf("idle %v %v", idle, err)
		}
		first, err := x.ScheduledAfter(ctx, "bl", "", 1)
		if err != nil || !slices.Equal(first, sids("a")) {
			t.Fatalf("first %v %v", first, err)
		}
		second, err := x.ScheduledAfter(ctx, "bl", first[0], 1)
		if err != nil || !slices.Equal(second, sids("b")) {
			t.Fatalf("second %v %v", second, err)
		}
		if err := x.SetNextDue(ctx, "u", sid("a"), time.Time{}); err != nil {
			t.Fatal(err)
		}
		if err := x.MarkClosed(ctx, "u", sid("b"), t0); err != nil {
			t.Fatal(err)
		}
		remaining, err := x.ScheduledAfter(ctx, "bl", "", 10)
		if err != nil || len(remaining) != 0 {
			t.Fatalf("remaining %v %v", remaining, err)
		}
		idle, err = x.IdleBefore(ctx, "bl", lifecycle.TargetFilter{}, t0.Add(2*time.Hour), "", 10)
		if err != nil || !slices.Equal(idle, sids("a", "c")) {
			t.Fatalf("idle after clear %v %v", idle, err)
		}
		if err := x.SetNextDue(ctx, "u", sid("missing"), t0); err != nil {
			t.Fatal(err)
		}
		if _, err := x.Get(ctx, "u", sid("missing")); !errors.Is(err, lifecycle.ErrNotFound) {
			t.Fatalf("resurrected row: %v", err)
		}
		if _, err := x.Put(ctx, &lifecycle.Session{ID: sid("put-due"), BusinessLine: "bl", EndUser: "u", CreatedAt: t0, LastInputAt: t0, NextDue: t0.Add(time.Hour)}); err != nil {
			t.Fatal(err)
		}
		row, err = x.Get(ctx, "u", sid("put-due"))
		if err != nil || !row.NextDue.Equal(t0.Add(time.Hour)) {
			t.Fatalf("put next due %v %v", row, err)
		}
	})
	t.Run("AbsoluteDeadline", func(t *testing.T) {
		x := newIndex(t)
		for _, row := range []*lifecycle.Session{
			{ID: sid("a"), BusinessLine: "bl", EndUser: "u", CreatedAt: t0, LastInputAt: t0, DeleteAt: t0.Add(time.Hour)},
			{ID: sid("b"), BusinessLine: "bl", EndUser: "u", CreatedAt: t0, LastInputAt: t0},
			{ID: sid("c"), BusinessLine: "other", EndUser: "u", CreatedAt: t0, LastInputAt: t0, DeleteAt: t0.Add(time.Hour)},
		} {
			if _, err := x.Put(ctx, row); err != nil {
				t.Fatal(err)
			}
		}
		if err := x.MarkClosed(ctx, "u", sid("c"), t0); err != nil {
			t.Fatal(err)
		}
		// 幂等重试也须携带真实 EndUser，不能让单库的冲突路径掩盖分片键缺失。
		if _, err := x.Put(ctx, &lifecycle.Session{ID: sid("a"), EndUser: "u", DeleteAt: t0.Add(9 * time.Hour)}); err != nil {
			t.Fatal(err)
		}
		row, err := x.Get(ctx, "u", sid("a"))
		if err != nil || !row.DeleteAt.Equal(t0.Add(time.Hour)) {
			t.Fatalf("deadline = %+v, %v", row, err)
		}
		for _, tc := range []struct {
			bl    string
			at    time.Time
			limit int
			want  []string
		}{
			{"bl", t0.Add(time.Hour), 10, nil},
			{"bl", t0.Add(2 * time.Hour), 10, sids("a")},
			{"", t0.Add(2 * time.Hour), 10, sids("a", "c")},
			{"", t0.Add(2 * time.Hour), 1, sids("a")},
		} {
			got, err := x.DueBefore(ctx, tc.bl, tc.at, "", tc.limit)
			if err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("due = %v, %v\nwant %v", got, err, tc.want)
			}
		}
		if err := x.Delete(ctx, "u", sid("a")); err != nil {
			t.Fatal(err)
		}
		if got, err := x.DueBefore(ctx, "bl", t0.Add(2*time.Hour), "", 10); err != nil || len(got) != 0 {
			t.Fatalf("deleted = %v, %v", got, err)
		}
	})
	t.Run("PutIsIdempotentAndTouchMonotonic", func(t *testing.T) {
		x := newIndex(t)
		put(t, x, "s1", "bl", "u1", t0)
		put(t, x, "s1", "bl", "other", t0.Add(time.Hour)) // 已存在：不变
		_ = x.Touch(ctx, "u1", sid("s1"), t0.Add(2*time.Hour))
		_ = x.Touch(ctx, "u1", sid("s1"), t0.Add(time.Hour)) // 回退：忽略
		s, err := x.Get(ctx, "u1", sid("s1"))
		if err != nil || s.EndUser != "u1" || !s.LastInputAt.Equal(t0.Add(2*time.Hour)) || !s.CreatedAt.Equal(t0) || !s.ClosedAt.IsZero() {
			t.Fatalf("get = %+v, %v", s, err)
		}
		if _, err := x.Get(ctx, "u1", sid("nope")); !errors.Is(err, lifecycle.ErrNotFound) {
			t.Fatalf("missing: %v", err)
		}
	})

	t.Run("ListPagesNewestFirstWithinScope", func(t *testing.T) {
		x := newIndex(t)
		for i := range 5 {
			put(t, x, fmt.Sprintf("s%d", i), "bl", "u1", t0.Add(time.Duration(i)*time.Minute))
		}
		put(t, x, "same-a", "bl", "u1", t0.Add(10*time.Minute)) // 同一时间：按 ID 区分顺序
		put(t, x, "same-b", "bl", "u1", t0.Add(10*time.Minute))
		put(t, x, "x", "bl", "u2", t0.Add(time.Hour))
		put(t, x, "y", "other", "u1", t0.Add(time.Hour))

		var got []string
		cursor := ""
		for range 10 {
			page, next, err := x.List(ctx, storage.SessionListQuery{BusinessLine: "bl", EndUser: "u1", Cursor: cursor, Limit: 3})
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range page {
				got = append(got, s.ID)
			}
			if next == "" {
				break
			}
			cursor = next
		}
		want := sids("same-b", "same-a", "s4", "s3", "s2", "s1", "s0")
		if !slices.Equal(got, want) {
			t.Fatalf("pages = %v, want %v", got, want)
		}
		all, _, _ := x.List(ctx, storage.SessionListQuery{BusinessLine: "bl", Limit: 100})
		if len(all) != 8 || all[0].ID != sid("x") {
			t.Fatalf("whole business line = %d, first %s", len(all), all[0].ID)
		}
		if _, _, err := x.List(ctx, storage.SessionListQuery{BusinessLine: "bl", EndUser: "u1", Cursor: "garbage", Limit: 3}); err == nil {
			t.Fatal("accepted an invalid cursor")
		}
	})

	t.Run("RetentionByTarget", func(t *testing.T) { runRetentionByTarget(t, newIndex(t)) })

	t.Run("RetentionQueriesAndDelete", func(t *testing.T) {
		x := newIndex(t)
		put(t, x, "old", "bl", "u1", t0)
		put(t, x, "new", "bl", "u1", t0.Add(48*time.Hour))
		put(t, x, "closed", "bl", "u2", t0)
		put(t, x, "elsewhere", "other", "u1", t0)
		_ = x.MarkClosed(ctx, "u2", sid("closed"), t0.Add(time.Hour))
		_ = x.MarkClosed(ctx, "u2", sid("closed"), t0.Add(5*time.Hour)) // 已关闭：不变

		all := lifecycle.TargetFilter{}
		idle, _ := x.IdleBefore(ctx, "bl", all, t0.Add(24*time.Hour), "", 10)
		if !slices.Equal(idle, sids("old")) {
			t.Fatalf("idle = %v", idle)
		}
		if c, _ := x.ClosedBefore(ctx, "bl", all, t0.Add(2*time.Hour), "", 10); !slices.Equal(c, sids("closed")) {
			t.Fatalf("closed before = %v", c)
		}
		if c, _ := x.ClosedBefore(ctx, "bl", all, t0.Add(30*time.Minute), "", 10); len(c) != 0 {
			t.Fatalf("closed before (too early) = %v", c)
		}
		// 顺序也是契约：调用方按它逐个删除，内存与 PG 不同序会让模拟测试的差分分叉。
		ids, _ := x.IDsOf(ctx, "bl", "u1")
		if !slices.Equal(ids, sids("new", "old")) {
			t.Fatalf("ids of u1 = %v", ids)
		}
		_ = x.Delete(ctx, "u1", sid("old"))
		if _, err := x.Get(ctx, "u1", sid("old")); !errors.Is(err, lifecycle.ErrNotFound) {
			t.Fatal("deleted session still indexed")
		}
	})
}

// RetentionByTarget：保留策略按目标覆盖。只含某个目标与排除若干目标的查询
// 互补，一个 Session 恰好落在一条规则中。
func runRetentionByTarget(t *testing.T, x lifecycle.Index) {
	ctx := context.Background()
	for _, s := range []*lifecycle.Session{
		{ID: sid("day1"), TargetID: "day"}, {ID: sid("day2"), TargetID: "day"}, {ID: sid("proj"), TargetID: "project"}, {ID: sid("chat"), TargetID: "assistant"},
	} {
		s.BusinessLine, s.EndUser, s.CreatedAt, s.LastInputAt = "bl", "u", t0, t0
		if _, err := x.Put(ctx, s); err != nil {
			t.Fatal(err)
		}
		if err := x.MarkClosed(ctx, s.EndUser, s.ID, t0.Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = x.Put(ctx, &lifecycle.Session{ID: sid("open"), BusinessLine: "bl", EndUser: "u", TargetID: "day", CreatedAt: t0, LastInputAt: t0})
	later := t0.Add(48 * time.Hour)
	cases := []struct {
		f            lifecycle.TargetFilter
		idle, closed []string
	}{
		{lifecycle.TargetFilter{Only: "day"}, sids("open"), sids("day1", "day2")},
		{lifecycle.TargetFilter{Except: []string{"day"}}, nil, sids("chat", "proj")},
		{lifecycle.TargetFilter{Except: []string{"day", "project"}}, nil, sids("chat")},
		{lifecycle.TargetFilter{Except: []string{}}, sids("open"), sids("chat", "day1", "day2", "proj")},
		{lifecycle.TargetFilter{Only: "missing"}, nil, nil},
	}
	for _, c := range cases {
		idle, err := x.IdleBefore(ctx, "bl", c.f, later, "", 10)
		if err != nil || !slices.Equal(idle, c.idle) {
			t.Errorf("idle %+v = %v, %v; want %v", c.f, idle, err, c.idle)
		}
		closed, err := x.ClosedBefore(ctx, "bl", c.f, later, "", 10)
		if err != nil || !slices.Equal(closed, c.closed) {
			t.Errorf("closed %+v = %v, %v; want %v", c.f, closed, err, c.closed)
		}
	}
}

func runDeletionsConformance(t *testing.T, newDeletions func(t *testing.T) lifecycle.Deletions) {
	runEndUserDeletions(t, newDeletions)
	ctx := context.Background()
	t.Run("MarkOnceCompleteAndPending", func(t *testing.T) {
		d := newDeletions(t)
		first, err := d.Mark(ctx, &lifecycle.Tombstone{SessionID: sid("s1"), BusinessLine: "bl", Reason: "end_user", RequestedAt: t0})
		if err != nil || !first {
			t.Fatalf("mark = %v, %v", first, err)
		}
		again, _ := d.Mark(ctx, &lifecycle.Tombstone{SessionID: sid("s1"), BusinessLine: "bl", Reason: "retention", RequestedAt: t0.Add(time.Hour)})
		if again {
			t.Fatal("second mark reported as new")
		}
		tb, err := d.Get(ctx, sid("s1"))
		if err != nil || tb.Reason != "end_user" || !tb.RequestedAt.Equal(t0) || !tb.CompletedAt.IsZero() {
			t.Fatalf("get = %+v, %v", tb, err)
		}
		if p, _ := d.Pending(ctx, "", 10); !slices.Equal(p, []string{sid("s1")}) {
			t.Fatalf("pending = %v", p)
		}
		_ = d.Complete(ctx, sid("s1"), t0.Add(time.Minute))
		if tb, _ := d.Get(ctx, sid("s1")); !tb.CompletedAt.Equal(t0.Add(time.Minute)) {
			t.Fatalf("completed at = %v", tb.CompletedAt)
		}
		if p, _ := d.Pending(ctx, "", 10); len(p) != 0 {
			t.Fatalf("pending after completion = %v", p)
		}
		if ok, _ := lifecycle.Deleted(ctx, d, sid("s1")); !ok {
			t.Fatal("Deleted = false")
		}
		if ok, _ := lifecycle.Deleted(ctx, d, sid("s2")); ok {
			t.Fatal("Deleted(unknown) = true")
		}
	})

	t.Run("RequestProgress", func(t *testing.T) {
		d := newDeletions(t)
		if err := d.CreateRequest(ctx, &lifecycle.Request{ID: "r1", BusinessLine: "bl", CreatedAt: t0}); err != nil {
			t.Fatal(err)
		}
		r, err := d.Request(ctx, "r1")
		if err != nil || r.Sessions != 0 || r.BusinessLine != "bl" {
			t.Fatalf("empty request = %+v, %v", r, err)
		}
		for _, id := range []string{"a", "b", "c"} {
			_, _ = d.Mark(ctx, &lifecycle.Tombstone{SessionID: sid(id), BusinessLine: "bl", Reason: "account_deletion", RequestID: "r1", RequestedAt: t0})
		}
		_, _ = d.Mark(ctx, &lifecycle.Tombstone{SessionID: sid("z"), BusinessLine: "bl", Reason: "end_user", RequestedAt: t0})
		_ = d.Complete(ctx, sid("b"), t0)
		if r, _ := d.Request(ctx, "r1"); r.Sessions != 3 || r.Completed != 1 {
			t.Fatalf("progress = %+v", r)
		}
		if _, err := d.Request(ctx, "nope"); !errors.Is(err, lifecycle.ErrNotFound) {
			t.Fatalf("missing request: %v", err)
		}
	})

	t.Run("WaitDeletedWakesOnMark", func(t *testing.T) {
		d := newDeletions(t)
		w, ok := d.(lifecycle.Watcher)
		if !ok {
			t.Skip("not a lifecycle.Watcher")
		}
		short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		if err := w.WaitDeleted(short, sid("s1")); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wait on a live session = %v", err)
		}
		done := make(chan error, 1)
		go func() { done <- w.WaitDeleted(ctx, sid("s1")) }()
		time.Sleep(50 * time.Millisecond) // 等待者已订阅
		if _, err := d.Mark(ctx, &lifecycle.Tombstone{SessionID: sid("s2"), BusinessLine: "bl", Reason: "user", RequestedAt: t0}); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Mark(ctx, &lifecycle.Tombstone{SessionID: sid("s1"), BusinessLine: "bl", Reason: "user", RequestedAt: t0}); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("waiter not woken by the deletion")
		}
		if err := w.WaitDeleted(ctx, sid("s1")); err != nil {
			t.Fatalf("wait on an already deleted session = %v", err)
		}
	})
}
