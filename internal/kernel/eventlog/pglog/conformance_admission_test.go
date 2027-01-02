package pglog_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// runUserAdmission 让所有存储重复同一批交错，防止用户额度依赖网关或单一内存实例。
func runUserAdmission(t *testing.T, setup func(*testing.T) (*clock.Fake, wakingStores)) {
	ctx := t.Context()
	class := workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}
	wake := func(user byte, limit int) workqueue.Wake {
		return workqueue.Wake{Class: class, Admission: workqueue.Admission{UserTag: workqueue.UserTag{user}, MaxActivePerUser: limit}}
	}
	const prefix = "ses_v1_000_000_"
	t.Run("UserAdmissionConcurrent", func(t *testing.T) {
		_, s := setup(t)
		type outcome struct {
			user int
			err  error
		}
		const contenders = 24
		start, results := make(chan struct{}), make(chan outcome, contenders)
		// 两个用户共享三个名额，每人最多两个，任一用户都不能被另一个挤出队列。
		for i := range contenders {
			go func() {
				u := i % 2
				w := wake(byte(u+1), 2)
				w.MaxReady = 3
				<-start
				_, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(fmt.Sprintf("%s%d", prefix, i)), 0, w, nil, ev("input"))
				results <- outcome{u, err}
			}()
		}
		close(start)
		var hits [2]int
		for range contenders {
			r := <-results
			if r.err == nil {
				hits[r.user]++
			} else if !errors.Is(r.err, workqueue.ErrFull) {
				t.Errorf("unexpected error: %v", r.err)
			}
		}
		if hits[0]+hits[1] != 3 || hits[0] < 1 || hits[1] < 1 {
			t.Fatalf("accepted per user: %v", hits)
		}
	})

	t.Run("UserAdmissionLifecycle", func(t *testing.T) {
		clk, s := setup(t)
		const a, b = prefix + "a", prefix + "b"
		user := wake(1, 1)
		add := func(id string, seq uint64, w workqueue.Wake, want error) {
			t.Helper()
			_, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(id), seq, w, nil, ev("input"))
			if !errors.Is(err, want) {
				t.Fatalf("%s at %d: got %v, want %v", id, seq, err, want)
			}
		}
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		claim := func(id string) *workqueue.Lease {
			t.Helper()
			l, err := s.Queue.Claim(ctx, "worker", time.Minute, workqueue.Pool{SessionID: id})
			must(err)
			return l
		}
		full := func() { t.Helper(); add(b, 0, user, workqueue.ErrFull) }
		add(a, 0, user, nil)
		full()
		l := claim(a)
		full()
		// 并发重试必须能找回回执。同一会话若在归还前再次提交，不重复占一个名额。
		add(a, 0, user, storage.ErrConflict)
		add(a, 1, user, nil)
		add(a, 2, workqueue.Wake{Class: class}, nil)
		must(s.Queue.Enqueue(ctx, a, class))
		must(s.Queue.Park(ctx, l, clk.Now().Add(2*time.Hour)))
		full() // 租约期间重新唤醒，停放未生效。
		old := claim(a)
		clk.Advance(time.Minute)
		full()
		l = claim(a)
		if err := s.Queue.Release(ctx, old, true); !errors.Is(err, workqueue.ErrLeaseLost) {
			t.Fatalf("old lease: %v", err)
		}
		must(s.Queue.Release(ctx, l, false))
		full()
		add(prefix+"other", 0, wake(2, 1), nil)
		must(s.Queue.Release(ctx, claim(a), true))
		add(b, 0, user, nil)
		must(s.Queue.Remove(ctx, b))
		add(a, 3, user, nil)
	})

	for _, duration := range []time.Duration{time.Minute, 2 * time.Hour} {
		t.Run("UserAdmissionPark/"+duration.String(), func(t *testing.T) {
			clk, s := setup(t)
			user := wake(1, 1)
			const first, second = prefix + "first", prefix + "second"
			if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(first), 0, user, nil, ev("one")); err != nil {
				t.Fatal(err)
			}
			lease, err := s.Queue.Claim(ctx, "worker", time.Minute, workqueue.Pool{})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Queue.Park(ctx, lease, clk.Now().Add(duration)); err != nil {
				t.Fatal(err)
			}
			if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(second), 0, user, nil, ev("two")); err != nil {
				t.Fatalf("park retained quota: %v", err)
			}
			// 满额拒绝不能唤醒原本停放的任务，普通事件恢复已有工作仍须畅通。
			if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(first), 1, user, nil, ev("three")); !errors.Is(err, workqueue.ErrFull) {
				t.Fatalf("capacity: %v", err)
			}
			if _, err := s.Queue.Claim(ctx, "worker", time.Minute, workqueue.Pool{SessionID: first}); !errors.Is(err, workqueue.ErrEmpty) {
				t.Fatalf("rejection woke parked work: %v", err)
			}
			if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(first), 1, workqueue.Wake{Class: class}, nil, ev("resume")); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Queue.Claim(ctx, "worker", time.Minute, workqueue.Pool{SessionID: first}); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("UserAdmissionInvalid", func(t *testing.T) {
		_, s := setup(t)
		for _, w := range []workqueue.Wake{wake(0, 1), wake(1, -1), wake(1, 0)} {
			if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(prefix+"invalid"), 0, w, nil, ev("invalid")); err == nil {
				t.Fatal("accepted incomplete user limit")
			}
		}
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(prefix+"invalid"), 0, wake(1, 1), nil); err == nil {
			t.Fatal("accepted empty bounded append")
		}
		if rows, err := s.Log.Read(ctx, prefix+"invalid", 0, 1); err != nil || len(rows) > 0 {
			t.Fatalf("invalid admission left events: %d %v", len(rows), err)
		}
	})
}
