package feed

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// countingLog 统计读取日志的次数。
type countingLog struct {
	eventlog.Log
	reads atomic.Int32
}

func (l *countingLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	l.reads.Add(1)
	return l.Log.Read(ctx, sid, after, limit)
}

// slowSink 在 gate 关闭之前阻塞每一次推送：一个跟不上的订阅者。
type slowSink struct {
	chanSink
	gate chan struct{}
}

func (s slowSink) Event(e *v1.Event) error { <-s.gate; return s.chanSink.Event(e) }

func appendN(t *testing.T, tx storage.SessionTx, from, n int) {
	t.Helper()
	for i := range n {
		e := &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: fmt.Sprint(from + i)}}}
		if err := appendEvents(context.Background(), tx, "ses_v1_000_000_s1", uint64(from+i-1), e); err != nil {
			t.Fatal(err)
		}
	}
}

func receive(t *testing.T, sink chanSink, from, to uint64) {
	t.Helper()
	for want := from; want <= to; want++ {
		select {
		case e := <-sink.events:
			if e.GetSeq() != want {
				t.Fatalf("got seq %d, want %d", e.GetSeq(), want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("seq %d never delivered", want)
		}
	}
}

// 同一 Session 的订阅者共用一个读者：新事件只读一次日志，与订阅数无关；跟不上的订阅者从日志补读，不丢事件、
// 不拖慢其他订阅者；最后一个订阅者离开后读者结束。
func TestHubSharesOneReader(t *testing.T) {
	synctest.Test(t, checkSharedReader)
}

func checkSharedReader(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cores := memstore.New(memstore.Options{}).CoreStores()
	log := &countingLog{Log: cores.Log}
	appendN(t, cores.SessionTx, 1, 3)
	hub := &Hub{Log: log}
	src := Source{Log: log, Live: live.Discard{}, Hub: hub}

	const subscribers = 20
	sinks := make([]chanSink, subscribers)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for i := range sinks {
		sinks[i] = chanSink{events: make(chan *v1.Event, 1024)}
		wg.Go(func() { _ = src.Stream(ctx, &session.State{SessionID: "ses_v1_000_000_s1"}, 0, sinks[i]) })
	}
	slow := slowSink{chanSink: chanSink{events: make(chan *v1.Event, 1024)}, gate: make(chan struct{})}
	release := sync.OnceFunc(func() { close(slow.gate) })
	defer release()
	wg.Go(func() { _ = src.Stream(ctx, &session.State{SessionID: "ses_v1_000_000_s1"}, 0, slow) })
	for _, s := range sinks {
		receive(t, s, 1, 3) // 各自补齐此前的事件
	}

	// 确认慢端已加入并阻塞于第一次写出，避免把迟到订阅者的首次读取误当成溢出补读。
	synctest.Wait()
	before := log.reads.Load()
	const fresh = max(100, followerBuffer+1)
	for i := range fresh {
		appendN(t, cores.SessionTx, 4+i, 1)
		for _, s := range sinks {
			receive(t, s, uint64(4+i), uint64(4+i))
		}
	}
	// 读者每次日志前进读一次（可能合并），加上慢订阅者跟不上时的补读；与 20 个订阅者无关。
	if reads := log.reads.Load() - before; reads > fresh+5 {
		t.Fatalf("%d log reads for %d events and %d subscribers", reads, fresh, subscribers+1)
	}
	synctest.Wait()
	blocked := log.reads.Load()
	release()
	receive(t, slow.chanSink, 1, 3+fresh)
	synctest.Wait()
	if reads := log.reads.Load() - blocked; reads != 1 {
		t.Fatalf("slow subscriber made %d catch-up reads, want 1", reads)
	}
	appendN(t, cores.SessionTx, 4+fresh, 1)
	receive(t, slow.chanSink, 4+fresh, 4+fresh)
	for _, s := range sinks {
		receive(t, s, 4+fresh, 4+fresh)
	}

	cancel()
	wg.Wait()
	if n := hub.readers(); n != 0 {
		t.Fatalf("%d readers left after every subscriber left", n)
	}
}

// 第一个订阅者的游标超过日志末尾时，共享读者不以它为起点：之后加入的订阅者照常收到新事件。
func TestHubIgnoresCursorBeyondHead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cores := memstore.New(memstore.Options{}).CoreStores()
	log := cores.Log
	appendN(t, cores.SessionTx, 1, 3)
	hub := &Hub{Log: log}
	src := Source{Log: log, Live: live.Discard{}, Hub: hub}
	st := &session.State{SessionID: "ses_v1_000_000_s1", Seq: 3}

	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	ahead := chanSink{events: make(chan *v1.Event, 16)}
	wg.Go(func() { _ = src.Stream(ctx, st, 1000, ahead) })
	for hub.readers() == 0 {
		time.Sleep(time.Millisecond)
	}
	normal := chanSink{events: make(chan *v1.Event, 16)}
	wg.Go(func() { _ = src.Stream(ctx, st, 0, normal) })
	receive(t, normal, 1, 3)
	appendN(t, cores.SessionTx, 4, 1)
	receive(t, normal, 4, 4)
	select {
	case e := <-ahead.events:
		t.Fatalf("subscriber with cursor 1000 got seq %d", e.GetSeq())
	default:
	}
}

func TestHubIndependentSessions(t *testing.T) {
	cores := memstore.New(memstore.Options{}).CoreStores()
	log := cores.Log
	h := &Hub{Log: log}
	_, leave := h.join("blocked", 0)
	defer leave()
	sh := h.sessions["blocked"]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	// 对另一会话完整执行加入、扇出和最后一次退出。
	result := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	go func() {
		f, stop := h.join("other", 0)
		// 拿住映射锁期间读者也应能扇出。
		h.mu.Lock()
		err := appendEvents(ctx, cores.SessionTx, "other", 0, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{}}})
		if err == nil {
			select {
			case batch := <-f.batches:
				if len(batch) != 1 || batch[0].GetSeq() != 1 {
					err = fmt.Errorf("批次错误 %v", batch)
				}
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		h.mu.Unlock()
		stop()
		result <- err
	}()
	if err := receiveStreamValue(ctx, t, result); err != nil {
		t.Fatal(err)
	}
}

func TestHubConcurrentJoinLeave(t *testing.T) {
	cores := memstore.New(memstore.Options{}).CoreStores()
	h := &Hub{Log: cores.Log}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := range 8 {
		id := fmt.Sprint(i)
		for range 4 {
			wg.Go(func() {
				for range 100 {
					_, leave := h.join(id, 0)
					leave()
					leave() // 重复退出不能释放别人的引用
				}
			})
		}
		wg.Go(func() {
			for seq := uint64(1); seq <= 50; seq++ {
				f, leave := h.join(id, seq-1)
				e := &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{}}}
				if err := appendEvents(ctx, cores.SessionTx, id, seq-1, e); err != nil {
					t.Error(err)
					leave()
					return
				}
				var got uint64
				for got < seq {
					select {
					case batch := <-f.batches:
						got = batch[len(batch)-1].GetSeq()
					case <-ctx.Done():
						t.Errorf("会话 %s 未收到序号 %d", id, seq)
						leave()
						return
					}
				}
				leave()
			}
		})
	}
	wg.Wait()
	if n := h.readers(); n != 0 {
		t.Fatalf("剩余 %d 个读者", n)
	}
}
