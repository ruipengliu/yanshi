package eventlogtest

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

// WakingStores 是同一存储上的日志、Session 工作队列与二者的原子组合。
type WakingStores struct {
	Log          eventlog.Log
	Queue        workqueue.Queue
	Waking       eventlog.WakingLog
	Inputs       inputindex.Store
	Interactions interaction.Store
}

// RunWaking 是 eventlog.WakingLog 的组合套件：追加与入队同时生效或同时不生效，
// 并与认领、挂起、释放、删除正确交错。每个用例获得全新的存储与虚拟时钟。
func RunWaking(t *testing.T, newStores func(t *testing.T, c clock.Clock) WakingStores) {
	ctx := context.Background()
	class := workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}
	setup := func(t *testing.T) (*clock.Fake, WakingStores) {
		c := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		return c, newStores(t, c)
	}
	claim := func(t *testing.T, q workqueue.Queue) *workqueue.Lease {
		t.Helper()
		l, err := q.Claim(ctx, "w", time.Minute, workqueue.Pool{})
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		return l
	}
	empty := func(t *testing.T, q workqueue.Queue) {
		t.Helper()
		if l, err := q.Claim(ctx, "w", time.Minute, workqueue.Pool{}); !errors.Is(err, workqueue.ErrEmpty) {
			t.Fatalf("claim = %+v, %v; want empty", l, err)
		}
	}

	t.Run("AppendsAndEnqueues", func(t *testing.T) {
		_, s := setup(t)
		head, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 0, class, nil, ev("a"), ev("b"))
		if err != nil || head != 2 {
			t.Fatalf("append = %d, %v", head, err)
		}
		got, err := eventlog.ReadAll(ctx, s.Log, "ses_v1_000_000_s", 0)
		if err != nil || len(got) != 2 || got[1].GetSeq() != 2 {
			t.Fatalf("read = %v, %v", ids(got), err)
		}
		if l := claim(t, s.Queue); l.SessionID != "ses_v1_000_000_s" || l.Class != class {
			t.Fatalf("lease = %+v", l)
		}
	})

	t.Run("ConflictLeavesQueueUnchanged", func(t *testing.T) {
		_, s := setup(t)
		const sid, id = "ses_v1_000_000_s", "interaction"
		open := &v2.Event{Payload: &v2.Event_InteractionOpened{InteractionOpened: &v2.InteractionOpened{
			ExecId: "exec", InteractionId: id, Version: 1,
		}}}
		if _, err := s.Log.Append(ctx, sid, 0, nil, open); err != nil {
			t.Fatal(err)
		}
		before, err := s.Interactions.Lookup(ctx, sid, id, 1)
		if err != nil || before.OpenedSeq != 1 {
			t.Fatalf("opening was not indexed: %+v, %v", before, err)
		}
		for _, expected := range []uint64{0, 2} {
			response := &v2.Event{Payload: &v2.Event_InteractionResponded{
				InteractionResponded: &v2.InteractionResponded{InteractionId: id, ResponseId: "rejected"},
			}}
			if _, err := s.Waking.AppendAndEnqueue(ctx, sid, expected, class, nil, response); !errors.Is(err, eventlog.ErrConflict) {
				t.Fatalf("expected %d: err = %v", expected, err)
			}
			seq, err := s.Interactions.Watermark(ctx, sid)
			if err != nil || seq != 1 {
				t.Fatalf("conflict advanced watermark: %d, %v", seq, err)
			}
			after, err := s.Interactions.Lookup(ctx, sid, id, seq)
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatalf("conflict changed interaction: %+v, %v", after, err)
			}
		}
		empty(t, s.Queue)
		// 以同一批事件重试（"提交成功但回包丢失"后的重试）：第一次生效，第二次冲突，队列中只有一项。
		e := ev("b")
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 1, class, nil, e); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 1, class, nil, ev("b")); !errors.Is(err, eventlog.ErrConflict) {
			t.Fatalf("retry err = %v", err)
		}
		l := claim(t, s.Queue)
		empty(t, s.Queue)
		if err := s.Queue.Release(ctx, l, true); err != nil {
			t.Fatal(err)
		}
		empty(t, s.Queue)
	})

	t.Run("ColdRedoLeavesQueueUnchanged", func(t *testing.T) {
		_, s := setup(t)
		const sid = "ses_v1_000_000_s"
		if _, err := s.Log.Append(ctx, sid, 0, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		if err := s.Interactions.DeleteSession(ctx, sid); err != nil {
			t.Fatal(err)
		}
		redo := &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{
			ExecId: "new", RedoOf: "old", InputId: "redo",
		}}}
		if _, err := s.Waking.AppendAndEnqueue(ctx, sid, 1, class, nil, redo); !errors.Is(err, interaction.ErrNotReady) {
			t.Fatalf("cold redo: %v", err)
		}
		events, err := s.Log.Read(ctx, sid, 1, 1)
		if err != nil || len(events) != 0 {
			t.Fatalf("cold redo left an event: %v, %v", events, err)
		}
		state, err := s.Inputs.State(ctx, sid)
		if err != nil || state.IndexedThroughSeq != 1 {
			t.Fatalf("cold redo advanced input index: %+v, %v", state, err)
		}
		seq, err := s.Interactions.Watermark(ctx, sid)
		if err != nil || seq != 0 {
			t.Fatalf("cold redo advanced interaction watermark: %d, %v", seq, err)
		}
		empty(t, s.Queue)
	})

	t.Run("WakesParked", func(t *testing.T) {
		c, s := setup(t)
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 0, class, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		l := claim(t, s.Queue)
		if err := s.Queue.Park(ctx, l, c.Now().Add(24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		empty(t, s.Queue)
		// 冲突不能把到期表恢复成可认领项，且恢复本身必须回滚。
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 0, class, nil, ev("conflict")); !errors.Is(err, eventlog.ErrConflict) {
			t.Fatalf("parked conflict = %v", err)
		}
		empty(t, s.Queue)
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 1, class, nil, ev("b")); err != nil {
			t.Fatal(err)
		}
		claim(t, s.Queue)
	})

	t.Run("DuringLeaseSurvivesParkAndRelease", func(t *testing.T) {
		c, s := setup(t)
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 0, class, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		// 持有者读到的日志不含随后的追加，据此挂起或以 done 释放：追加仍须被看到。
		l := claim(t, s.Queue)
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 1, class, nil, ev("b")); err != nil {
			t.Fatal(err)
		}
		if err := s.Queue.Park(ctx, l, c.Now().Add(24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		l = claim(t, s.Queue)
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 2, class, nil, ev("c")); err != nil {
			t.Fatal(err)
		}
		if err := s.Queue.Release(ctx, l, true); err != nil {
			t.Fatal(err)
		}
		claim(t, s.Queue)
	})

	t.Run("NoResurrectionAfterDelete", func(t *testing.T) {
		_, s := setup(t)
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 0, class, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		// 删除（ADR-0015）：清除日志与队列项之后，基于旧投影的迟到写入冲突，不留下队列项。
		if err := s.Queue.Remove(ctx, "ses_v1_000_000_s"); err != nil {
			t.Fatal(err)
		}
		if err := s.Log.Delete(ctx, "ses_v1_000_000_s"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 1, class, nil, ev("b")); !errors.Is(err, eventlog.ErrConflict) {
			t.Fatalf("late append err = %v", err)
		}
		empty(t, s.Queue)
	})

	t.Run("InvalidEventsLeaveQueueUnchanged", func(t *testing.T) {
		_, s := setup(t)
		bad := ev("a")
		bad.GetInputAccepted().ExecId = "\xff" // 非法 UTF-8 无法序列化
		if _, err := s.Waking.AppendAndEnqueue(ctx, "ses_v1_000_000_s", 0, class, nil, bad); err == nil {
			t.Fatal("append of unserializable event succeeded")
		}
		empty(t, s.Queue)
	})
}
