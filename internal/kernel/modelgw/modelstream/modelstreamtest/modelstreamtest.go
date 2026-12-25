// Package modelstreamtest 对内存与 PG 模型流账本执行同一套一致性用例。
package modelstreamtest

import (
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func Run(t *testing.T, newStore func(*testing.T, *clock.Fake) modelstream.Store) {
	t.Helper()
	t.Run("cancel_and_takeover", func(t *testing.T) {
		ctx := t.Context()
		clk := clock.NewFake(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
		s := newStore(t, clk)
		key := modelstream.Key{SessionID: "session", Key: "run", ExecID: "exec", Epoch: math.MaxUint64, Generation: math.MaxUint64}
		ttl := time.Minute
		lease, err := modelstream.Admit(ctx, s, key, modelstream.Model, "owner", ttl)
		if err != nil || lease.OwnerEpoch != 1 || !lease.LeaseUntil.Equal(clk.Now().Add(ttl)) {
			t.Fatalf("准入 %+v，错误 %v", lease, err)
		}
		if _, err := modelstream.Admit(ctx, s, key, modelstream.Model, "other", ttl); !errors.Is(err, modelstream.ErrExists) {
			t.Fatalf("重复准入 %v", err)
		}
		otherEpoch := key
		otherEpoch.Epoch--
		if _, err := modelstream.Cancel(ctx, s, otherEpoch, "wrong", "requested"); !errors.Is(err, modelstream.ErrMissing) {
			t.Fatalf("跨执行代次取消 %v", err)
		}
		clk.Advance(ttl / 2)
		renewed, err := modelstream.Renew(ctx, s, lease, ttl)
		if err != nil || !renewed.LeaseUntil.Equal(clk.Now().Add(ttl)) {
			t.Fatalf("续租 %+v，错误 %v", renewed, err)
		}
		cancelled, err := modelstream.Cancel(ctx, s, key, "cancel1", "requested")
		if err != nil || cancelled.Cancel.ID != "cancel1" || !cancelled.Cancel.At.Equal(clk.Now()) {
			t.Fatalf("取消 %+v，错误 %v", cancelled, err)
		}
		clk.Advance(ttl / 2)
		repeat, err := modelstream.Cancel(ctx, s, key, "cancel2", "requested")
		if err != nil || repeat.Cancel.ID != "cancel1" || !repeat.Cancel.At.Equal(cancelled.Cancel.At) {
			t.Fatalf("重复取消 %+v，错误 %v", repeat, err)
		}
		current, err := modelstream.Renew(ctx, s, lease, ttl)
		if err != nil || current.Cancel.ID != "cancel1" || !current.LeaseUntil.Equal(renewed.LeaseUntil) {
			t.Fatalf("续租未观测到取消 %+v，错误 %v", current, err)
		}
		if rows, err := s.Due(ctx, 10); err != nil || len(rows) != 0 {
			t.Fatalf("租约过早到期 %v，错误 %v", rows, err)
		}
		clk.Advance(ttl / 2)
		rows, err := s.Due(ctx, 10)
		if err != nil || len(rows) != 1 || rows[0].Key != key {
			t.Fatalf("扫描到期 %v，错误 %v", rows, err)
		}
		results := make(chan bool, 2)
		var wg sync.WaitGroup
		for _, owner := range []string{"janitor1", "janitor2"} {
			wg.Go(func() {
				ok, err := modelstream.Expire(ctx, s, rows[0], owner, "expired")
				if err != nil {
					t.Errorf("接管 %v", err)
				}
				results <- ok
			})
		}
		wg.Wait()
		first := <-results
		second := <-results
		if first == second {
			t.Fatal("到期租约必须恰好被接管一次")
		}
		final, err := s.Get(ctx, key)
		if err != nil || final.OwnerEpoch != 2 || final.Owner == lease.Owner || final.Status != modelstream.Unknown ||
			final.Evidence != "" || final.Usage != nil || final.Cancel.ID != "cancel1" {
			t.Fatalf("终态 %+v，错误 %v", final, err)
		}
		if _, err := modelstream.Renew(ctx, s, lease, ttl); !errors.Is(err, modelstream.ErrFenced) {
			t.Fatalf("旧 owner 续租 %v", err)
		}
		if _, err := modelstream.Finish(ctx, s, lease, modelstream.ProviderCompleted, &usage.Entry{ID: "late"}); !errors.Is(err, modelstream.ErrFenced) {
			t.Fatalf("旧 owner 提交终止与用量 %v", err)
		}
		if err := s.DeleteSession(ctx, key.SessionID); err != nil {
			t.Fatal(err)
		}
		if exists, err := s.HasSession(ctx, key.SessionID); err != nil || exists {
			t.Fatalf("删除后残留 %v，错误 %v", exists, err)
		}
		if _, err := modelstream.Finish(ctx, s, lease, "", nil); !errors.Is(err, modelstream.ErrFenced) {
			t.Fatalf("删除后旧 owner 写入 %v", err)
		}
	})

	t.Run("terminal_receipt", func(t *testing.T) {
		ctx := t.Context()
		s := newStore(t, clock.NewFake(time.Now()))
		key := modelstream.Key{Key: "run", SessionID: "session", Generation: 1}
		lease, err := modelstream.Admit(ctx, s, key, modelstream.Model, "owner", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := modelstream.Finish(ctx, s, lease, modelstream.ProviderCompleted, &usage.Entry{
			ID: "receipt", EndUser: "user", InputTokens: 12,
		}); err != nil {
			t.Fatal(err)
		}
		rows, err := s.Due(ctx, 10)
		if err != nil || len(rows) != 1 || rows[0].Status != modelstream.Ended || rows[0].Evidence != modelstream.ProviderCompleted ||
			rows[0].Usage == nil || rows[0].Usage.InputTokens != 12 {
			t.Fatalf("待结清回执 %+v，错误 %v", rows, err)
		}
		if ok, err := modelstream.MarkSettled(ctx, s, rows[0]); err != nil || !ok {
			t.Fatalf("确认结清 %v %v", ok, err)
		}
		if ok, err := modelstream.MarkSettled(ctx, s, rows[0]); err != nil || ok {
			t.Fatalf("重复确认 %v %v", ok, err)
		}
		if next, err := s.Due(ctx, 10); err != nil || len(next) != 0 {
			t.Fatalf("已结清仍可见 %v，错误 %v", next, err)
		}
		if _, err := modelstream.Cancel(ctx, s, key, "late", "requested"); !errors.Is(err, modelstream.ErrMissing) {
			t.Fatalf("完成后首次取消 %v", err)
		}
	})
	t.Run("expire_without_cancel_and_repeat", func(t *testing.T) {
		ctx := t.Context()
		clk := clock.NewFake(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
		s := newStore(t, clk)
		key := modelstream.Key{SessionID: "session", Key: "call"}
		lease, err := modelstream.Admit(ctx, s, key, modelstream.Call, "owner", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		clk.Advance(time.Minute)
		if ok, err := modelstream.Expire(ctx, s, lease, "janitor", "expiration"); err != nil || !ok {
			t.Fatalf("封代 %v，错误 %v", ok, err)
		}
		row, err := s.Get(ctx, key)
		if err != nil || row.Kind != modelstream.Call || row.Status != modelstream.Unknown || row.OwnerEpoch != 2 ||
			row.Cancel.ID != "expiration" || row.Cancel.Reason != "owner_expired" || !row.Cancel.At.Equal(clk.Now()) {
			t.Fatalf("过期终态 %+v，错误 %v", row, err)
		}
		clk.Advance(time.Minute)
		repeat, err := modelstream.Cancel(ctx, s, key, "retry", "requested")
		if err != nil || repeat.Status != modelstream.Unknown || repeat.Cancel.ID != row.Cancel.ID ||
			repeat.Cancel.Reason != row.Cancel.Reason || !repeat.Cancel.At.Equal(row.Cancel.At) {
			t.Fatalf("过期后重复取消 %+v，错误 %v", repeat, err)
		}
	})

	t.Run("repeat_cancel_after_owner_close", func(t *testing.T) {
		ctx := t.Context()
		clk := clock.NewFake(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
		s := newStore(t, clk)
		key := modelstream.Key{SessionID: "session", Key: "call"}
		lease, err := modelstream.Admit(ctx, s, key, modelstream.Call, "owner", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		cancelled, err := modelstream.Cancel(ctx, s, key, "cancel", "requested")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := modelstream.Finish(ctx, s, lease, modelstream.OwnerClosed, nil); err != nil {
			t.Fatal(err)
		}
		clk.Advance(time.Minute)
		repeat, err := modelstream.Cancel(ctx, s, key, "retry", "later")
		if err != nil || repeat.Status != modelstream.Ended || repeat.Evidence != modelstream.OwnerClosed ||
			repeat.Cancel.ID != cancelled.Cancel.ID || repeat.Cancel.Reason != cancelled.Cancel.Reason || !repeat.Cancel.At.Equal(cancelled.Cancel.At) {
			t.Fatalf("正常结束后重复取消 %+v，错误 %v", repeat, err)
		}
	})

	t.Run("due_keeps_separate_limits", func(t *testing.T) {
		ctx := t.Context()
		clk := clock.NewFake(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
		s := newStore(t, clk)
		for _, k := range []string{"oldest", "next"} {
			key := modelstream.Key{SessionID: "session", Key: k, Generation: 1}
			lease, err := modelstream.Admit(ctx, s, key, modelstream.Model, "owner", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := modelstream.Finish(ctx, s, lease, modelstream.ProviderCompleted, &usage.Entry{ID: k}); err != nil {
				t.Fatal(err)
			}
		}
		clk.Advance(time.Minute)
		for _, k := range []string{"first", "second"} {
			key := modelstream.Key{SessionID: "session", Key: k, Generation: 1}
			if _, err := modelstream.Admit(ctx, s, key, modelstream.Speech, "owner", time.Minute); err != nil {
				t.Fatal(err)
			}
		}
		clk.Advance(time.Minute)
		for _, limit := range []int{0, -1} {
			if rows, err := s.Due(ctx, limit); err != nil || len(rows) != 0 {
				t.Fatalf("非正上限 %d 返回 %d 条: %v", limit, len(rows), err)
			}
		}
		for _, want := range []string{"first", "second"} {
			rows, err := s.Due(ctx, 1)
			if err != nil || len(rows) != 2 {
				t.Fatalf("扫描独立批次 %v，错误 %v", rows, err)
			}
			var expired, pending modelstream.Record
			for _, row := range rows {
				switch row.Status {
				case modelstream.Active:
					expired = row
				case modelstream.Ended:
					pending = row
				}
			}
			if expired.Key.Key != want || pending.Usage == nil || pending.Usage.ID != "next" {
				t.Fatalf("计量待结清不能挡住到期租约: %+v", rows)
			}
			if ok, err := modelstream.Expire(ctx, s, expired, "janitor", "expiry"); err != nil || !ok {
				t.Fatalf("接管 %v，错误 %v", ok, err)
			}
		}
	})

}
