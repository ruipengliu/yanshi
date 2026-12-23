package channel_test

import (
	"context"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
)

type failedWait struct {
	*presence.Mem
	waits atomic.Int32
}

func (s *failedWait) Wait(ctx context.Context, sid string, v uint64) error {
	if s.waits.Add(1) <= 3 {
		return context.DeadlineExceeded
	}
	return s.Mem.Wait(ctx, sid, v)
}

func TestPresenceWaitFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, mem, sid := setup(t)
		store := &failedWait{Mem: mem}
		h.Presence.Store = store
		c := h.Open(t.Context(), me, new(outbox).send)
		defer c.Close()
		c.Handle(subscribe(sid))
		synctest.Wait()
		if store.waits.Load() != 1 {
			t.Errorf("immediate waits = %d, want 1", store.waits.Load())
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if store.waits.Load() != 2 {
			t.Errorf("waits after retry = %d, want 2", store.waits.Load())
		}
	})
}

func TestPresenceSendFailureEndsSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, mem, sid := setup(t)
		h.Presence.Store = mem
		c := h.Open(t.Context(), me, func(m *v2.GatewayMessage) error {
			if m.GetPresence() != nil {
				return context.Canceled
			}
			return nil
		})
		defer c.Close()
		c.Handle(subscribe(sid))
		synctest.Wait()
		if es, _, err := mem.List(t.Context(), sid, time.Now()); err != nil || len(es) != 0 {
			t.Fatalf("presence after send failure: %v, %v", es, err)
		}
	})
}

type subscriptionLog struct {
	eventlog.Log
	canceledReads atomic.Int32
}

func (l *subscriptionLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v2.Event, error) {
	if ctx.Err() != nil {
		l.canceledReads.Add(1)
	}
	return l.Log.Read(ctx, sid, after, limit)
}

type gatedPresence struct {
	*presence.Mem
	release chan struct{}
	puts    atomic.Int32
}

func (s *gatedPresence) Put(ctx context.Context, e *presence.Entry) error {
	s.puts.Add(1)
	return s.Mem.Put(ctx, e)
}

func (s *gatedPresence) Remove(ctx context.Context, sid, conn string) error {
	<-s.release
	return s.Mem.Remove(ctx, sid, conn)
}

// 首个订阅仍在写出时，重复订阅与退订重订都只更新目标，不得另起等待者。
func TestSupersededSubscriptionsSkipLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, mem, sid := setup(t)
		if err := h.Service.Close(t.Context(), sid, "test", "done"); err != nil {
			t.Fatal(err)
		}
		store := &gatedPresence{Mem: mem, release: make(chan struct{})}
		h.Presence.Store = store
		log := &subscriptionLog{Log: h.Service.Store.Log}
		h.Service.Store.Log = log
		blocked := make(chan struct{})
		events := make(chan uint64, 32)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c := h.Open(ctx, me, func(m *v2.GatewayMessage) error {
			if e := m.GetEvent(); e != nil {
				events <- e.GetSeq()
				<-blocked
			}
			if m.GetSubscriptionEnded() != nil {
				t.Error("unexpected subscription end")
			}
			return nil
		})
		c.Handle(subscribe(sid))
		synctest.Wait()

		// 只标记替换请求派生的 goroutine，避免把进程内其他并发任务算入。
		pprof.Do(t.Context(), pprof.Labels("channel_test", "resubscribe"), func(context.Context) {
			for range 20 {
				c.Handle(subscribe(sid))
			}
			c.Handle(&v2.NodeMessage{Msg: &v2.NodeMessage_Unsubscribe{Unsubscribe: &v2.Unsubscribe{SessionId: sid}}})
			last := subscribe(sid)
			last.GetSubscribe().AfterSeq = 1
			c.Handle(last)
		})
		synctest.Wait()
		var stacks strings.Builder
		if err := pprof.Lookup("goroutine").WriteTo(&stacks, 1); err != nil {
			t.Error(err)
		}
		if strings.Contains(stacks.String(), "resubscribe") {
			t.Error("replacement spawned a waiting goroutine")
		}
		close(blocked)
		synctest.Wait()
		if store.puts.Load() != 1 || len(events) != 1 || <-events != 1 {
			t.Error("expected only the first event before removal")
		}
		close(store.release)
		synctest.Wait()
		if store.puts.Load() != 2 || !mem.HasSession(sid) || len(events) != 1 || <-events != 2 {
			t.Error("expected presence and only seq 2 after resubscribe")
		}
		// 再次替换，在旧记录撤下前断开连接，不能启动待处理的订阅。
		store.release = make(chan struct{})
		c.Handle(subscribe(sid))
		synctest.Wait()
		cancel()
		close(store.release)
		c.Close()
		if store.puts.Load() != 2 || log.canceledReads.Load() != 0 || mem.HasSession(sid) {
			t.Fatalf("puts = %d, canceled reads = %d, presence remains = %v", store.puts.Load(), log.canceledReads.Load(), mem.HasSession(sid))
		}
	})
}
