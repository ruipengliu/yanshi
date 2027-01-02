package feed

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

// 通知已到，但前两次读取无法取得对应事件。
type delayedLog struct {
	eventlog.Log
	reads atomic.Int32
}

func (l *delayedLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	switch l.reads.Add(1) {
	case 1:
		return nil, nil
	case 2:
		return nil, context.DeadlineExceeded
	}
	return l.Log.Read(ctx, sid, after, limit)
}

func TestHubEmptyReadBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cores := memstore.New(memstore.Options{}).CoreStores()
		l := &delayedLog{Log: cores.Log}
		appendN(t, cores.SessionTx, 1, 2)
		h := &Hub{Log: l}
		f, leave := h.join("ses_v1_000_000_s1", 0)
		defer leave()
		synctest.Wait()
		if l.reads.Load() != 1 {
			t.Errorf("immediate reads = %d, want 1", l.reads.Load())
		}
		time.Sleep(3 * waitRetryMin)
		synctest.Wait()
		select {
		case batch := <-f.batches:
			if len(batch) != 2 || batch[0].GetSeq() != 1 || batch[1].GetSeq() != 2 {
				t.Fatal(batch)
			}
		default:
			t.Fatal("missing batch after recovery")
		}
	})
}

type drainingLog struct {
	eventlog.Log
	release chan struct{}
}

func (l drainingLog) Wait(ctx context.Context, sid string, after uint64) (uint64, error) {
	<-ctx.Done()
	<-l.release
	return 0, ctx.Err()
}

func TestHubLastLeaveDrainsOutsideLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := drainingLog{memstore.New(memstore.Options{}).CoreStores().Log, make(chan struct{})}
		h := &Hub{Log: l}
		_, leave := h.join("s", 0)
		synctest.Wait()
		done := make(chan struct{})
		go func() { leave(); close(done) }()
		synctest.Wait()
		select {
		case <-done:
			t.Error("leave returned while Wait was still running")
		default:
		}
		_, leaveNew := h.join("s", 0)
		close(l.release)
		<-done
		leaveNew()
		if h.readers() != 0 {
			t.Fatal("reader left after resubscribe")
		}
	})
}

// 慢端写第一条时已收到删除通知，不能继续发送同一批里的第二条。
func TestDeletionStopsSlowBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cores := memstore.New(memstore.Options{}).CoreStores()
		l := cores.Log
		appendN(t, cores.SessionTx, 1, 2)
		dels := cores.Deletions
		src := Source{Log: l, Hub: &Hub{Log: l}, Live: live.Discard{}, Deletions: dels}
		const sid = "ses_v1_000_000_s1"
		sink := slowSink{chanSink: chanSink{events: make(chan *v1.Event, 2)}, gate: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- src.Stream(t.Context(), &session.State{SessionID: sid}, 0, sink) }()
		synctest.Wait()
		_, err := dels.Mark(t.Context(), &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl", Reason: "user", RequestedAt: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		close(sink.gate)
		if err := <-done; !errors.Is(err, ErrDeleted) || len(sink.events) != 1 {
			t.Fatalf("stream ended with %v, sent %d events", err, len(sink.events))
		}
	})
}
