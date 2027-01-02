package pglog_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// wakingStores 是同一存储上的日志、Session 工作队列与单会话事务的原子组合。
type wakingStores struct {
	Log          eventlog.Log
	Queue        workqueue.Queue
	SessionTx    storage.SessionTx
	Inputs       storage.InputIndexStore
	Interactions storage.InteractionIndexStore
}

// RunWaking 是单会话原子追加与入队的组合套件：追加与入队同时生效或同时不生效，
// 并与认领、挂起、释放、删除正确交错。每个用例获得全新的存储与虚拟时钟。
func runWakingConformance(t *testing.T, newStores func(t *testing.T, c clock.Clock) wakingStores) {
	ctx := context.Background()
	class := workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}
	unbounded := workqueue.Wake{Class: class}
	setup := func(t *testing.T) (*clock.Fake, wakingStores) {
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

	runUserAdmission(t, setup)

	t.Run("RejectIncompleteAppend", func(t *testing.T) {
		_, s := setup(t)
		for i, tc := range []struct {
			line, user string
			empty      bool
		}{{"bl", "", false}, {"", "owner", false}, {"bl", "owner", true}, {"", "", true}} {
			sid := fmt.Sprintf("ses_v1_000_000_incomplete%d", i)
			scope := lifecycle.Scope{SessionID: sid, BusinessLine: tc.line, EndUser: tc.user}
			var batch []*v1.Event
			if !tc.empty {
				batch = []*v1.Event{ev("bad")}
			}
			if _, err := appendAndEnqueue(ctx, s.SessionTx, scope, 0, unbounded, nil, batch...); err == nil {
				t.Errorf("accepted incomplete waking append %d", i)
			}
			if !tc.empty {
				if _, err := appendEvents(ctx, s.SessionTx, scope, 0, nil, batch...); err == nil {
					t.Errorf("accepted incomplete append %d", i)
				}
			}
			if events, err := eventlog.ReadAll(ctx, s.Log, sid, 0); err != nil || len(events) != 0 {
				t.Errorf("incomplete append %d left events or failed read", i)
			}
		}
		empty(t, s.Queue)
	})

	t.Run("AdmissionConcurrent", func(t *testing.T) {
		_, s := setup(t)
		const contenders, limit = 24, 3
		wake := workqueue.Wake{Class: class, Admission: workqueue.Admission{MaxReady: limit}}
		type result struct {
			sid string
			err error
		}
		start, done := make(chan struct{}), make(chan result, contenders)
		for i := range contenders {
			go func() {
				sid := fmt.Sprintf("ses_v1_000_000_w%d", i)
				e := ev("input")
				e.GetInputAccepted().InputId = "first"
				<-start
				_, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(sid), 0, wake, nil, e)
				done <- result{sid, err}
			}()
		}
		close(start)
		var accepted, denied []string
		var results [contenders]result
		for i := range results {
			results[i] = <-done
		}
		inspector, ok := s.Queue.(workqueue.Inspector)
		if !ok {
			t.Fatal("cannot check queue membership")
		}
		for _, r := range results {
			switch {
			case r.err == nil:
				accepted = append(accepted, r.sid)
			case errors.Is(r.err, workqueue.ErrFull):
				denied = append(denied, r.sid)
			}
			// 即使丢回包也核对全部请求。超时既不是确认成功，也不能当作队满。
			rows, logErr := eventlog.ReadAll(ctx, s.Log, r.sid, 0)
			indexed, indexErr := s.Inputs.HasSession(ctx, r.sid)
			seq, interactionErr := s.Interactions.Watermark(ctx, r.sid)
			queued, queueErr := inspector.Contains(ctx, r.sid)
			if err := errors.Join(logErr, indexErr, interactionErr, queueErr); err != nil {
				t.Errorf("inspect admission: %v", err)
				continue
			}
			committed := len(rows) == 1 && rows[0].GetInputAccepted().GetInputId() == "first" && indexed && seq == 1 && queued
			absent := len(rows) == 0 && !indexed && seq == 0 && !queued
			matches := r.err == nil && committed || errors.Is(r.err, workqueue.ErrFull) && absent
			if !matches {
				t.Errorf("admission err=%v events=%d indexed=%t watermark=%d queued=%t", r.err, len(rows), indexed, seq, queued)
			}
		}
		if len(accepted) != limit || len(denied) != contenders-limit {
			t.Fatalf("accepted %d, denied %d, limit %d", len(accepted), len(denied), limit)
		}
		// 写冲突优先于队满，调用方才能在重算时找回成功回执。
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(accepted[0]), 0, wake, nil, ev("retry")); !errors.Is(err, eventlog.ErrConflict) && !errors.Is(err, storage.ErrConflict) {
			t.Fatalf("stale write at capacity: %v", err)
		}
		// 领取释放一个等待名额，即使持有者仍在处理。
		first := claim(t, s.Queue)
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(denied[0]), 0, wake, nil, ev("retry")); err != nil {
			t.Fatal(err)
		}
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(denied[1]), 0, wake, nil, ev("extra")); !errors.Is(err, workqueue.ErrFull) {
			t.Fatalf("over-admitted: %v", err)
		}
		if err := s.Queue.Release(ctx, first, true); err != nil {
			t.Fatal(err)
		}
		for range limit {
			if err := s.Queue.Release(ctx, claim(t, s.Queue), true); err != nil {
				t.Fatal(err)
			}
		}
		empty(t, s.Queue)
	})

	t.Run("AdmissionScopeAndDue", func(t *testing.T) {
		clk, s := setup(t)
		wake := workqueue.Wake{Class: class, Admission: workqueue.Admission{MaxReady: 1}}
		submit := func(name string, w workqueue.Wake, want error) {
			t.Helper()
			_, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_"+name), 0, w, nil, ev(name))
			if !errors.Is(err, want) {
				t.Fatalf("%s: %v, want %v", name, err, want)
			}
		}
		submit("parked", wake, nil)
		if err := s.Queue.Park(ctx, claim(t, s.Queue), clk.Now().Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		submit("leased", wake, nil)
		leased := claim(t, s.Queue)
		clk.Advance(time.Minute)
		submit("full", wake, workqueue.ErrFull)
		if err := s.Queue.Remove(ctx, leased.SessionID); err != nil {
			t.Fatal(err)
		}
		submit("full", wake, workqueue.ErrFull)
		if err := s.Queue.Remove(ctx, "ses_v1_000_000_parked"); err != nil {
			t.Fatal(err)
		}
		submit("available", wake, nil)
		expired := claim(t, s.Queue)
		clk.Advance(time.Minute)
		submit("full", wake, workqueue.ErrFull)
		if err := s.Queue.Renew(ctx, expired, time.Minute); !errors.Is(err, workqueue.ErrLeaseLost) {
			t.Fatalf("expired lease: %v", err)
		}
		other := wake
		other.Class.BusinessLine = "other"
		submit("other", other, nil)
		other.Class = workqueue.Class{BusinessLine: class.BusinessLine, Priority: workqueue.Background}
		submit("background", other, nil)
		submit("unbounded", workqueue.Wake{Class: class}, nil)
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_empty"), 0, wake, nil); err == nil {
			t.Fatal("bounded empty append accepted")
		}
		wake.MaxReady = -1
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_invalid"), 0, wake, nil, ev("invalid")); err == nil {
			t.Fatal("negative limit accepted")
		}
	})

	t.Run("AppendsAndEnqueues", func(t *testing.T) {
		_, s := setup(t)
		head, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, unbounded, nil, ev("a"), ev("b"))
		if err != nil || head != 2 {
			t.Fatalf("append = %d, %v", head, err)
		}
		got, err := eventlog.ReadAll(ctx, s.Log, "ses_v1_000_000_s", 0)
		if err != nil || len(got) != 2 || got[1].GetSeq() != 2 {
			t.Fatalf("read = %v, %v", eventIDs(got), err)
		}
		if l := claim(t, s.Queue); l.SessionID != "ses_v1_000_000_s" || l.Class != class {
			t.Fatalf("lease = %+v", l)
		}
	})

	t.Run("ConflictLeavesQueueUnchanged", func(t *testing.T) {
		_, s := setup(t)
		const sid, id = "ses_v1_000_000_s", "interaction"
		open := &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: id, AdapterId: "interaction", CapabilityVersion: "1", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
			Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{ExecId: "exec", Version: 1}},
		}}}
		if _, err := appendEvents(ctx, s.SessionTx, lifecycle.SessionOnly(sid), 0, nil, open); err != nil {
			t.Fatal(err)
		}
		before, err := s.Interactions.Lookup(ctx, sid, id, 1)
		if err != nil || before.OpenedSeq != 1 {
			t.Fatalf("opening was not indexed: %+v, %v", before, err)
		}
		for _, expected := range []uint64{0, 2} {
			response := &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: id, FactId: "rejected", ReceiverReceiptId: "rejected", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION, InteractionVersion: 1,
			}}}
			if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(sid), expected, unbounded, nil, response); !errors.Is(err, eventlog.ErrConflict) && !errors.Is(err, storage.ErrConflict) {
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
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 1, unbounded, nil, e); err != nil {
			t.Fatal(err)
		}
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 1, unbounded, nil, ev("b")); !errors.Is(err, eventlog.ErrConflict) && !errors.Is(err, storage.ErrConflict) {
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
		if _, err := appendEvents(ctx, s.SessionTx, lifecycle.SessionOnly(sid), 0, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		if err := s.Interactions.DeleteSession(ctx, sid); err != nil {
			t.Fatal(err)
		}
		redo := &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: "new", RedoOf: "old", InputId: "redo",
		}}}
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(sid), 1, unbounded, nil, redo); !errors.Is(err, eventlog.ErrInteractionIndexNotReady) && !errors.Is(err, storage.ErrNotReady) {
			t.Fatalf("cold redo: %v", err)
		}
		events, err := s.Log.Read(ctx, sid, 1, 1)
		if err != nil || len(events) != 0 {
			t.Fatalf("cold redo left an event: %v, %v", events, err)
		}
		inSeq, err := s.Inputs.Watermark(ctx, sid)
		if err != nil || inSeq != 1 {
			t.Fatalf("cold redo advanced input index: %d, %v", inSeq, err)
		}
		seq, err := s.Interactions.Watermark(ctx, sid)
		if err != nil || seq != 0 {
			t.Fatalf("cold redo advanced interaction watermark: %d, %v", seq, err)
		}
		empty(t, s.Queue)
	})

	t.Run("WakesParked", func(t *testing.T) {
		c, s := setup(t)
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, unbounded, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		l := claim(t, s.Queue)
		if err := s.Queue.Park(ctx, l, c.Now().Add(24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		empty(t, s.Queue)
		// 冲突不能把到期表恢复成可认领项，且恢复本身必须回滚。
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, unbounded, nil, ev("conflict")); !errors.Is(err, eventlog.ErrConflict) && !errors.Is(err, storage.ErrConflict) {
			t.Fatalf("parked conflict = %v", err)
		}
		empty(t, s.Queue)
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 1, unbounded, nil, ev("b")); err != nil {
			t.Fatal(err)
		}
		claim(t, s.Queue)
	})

	t.Run("DuringLeaseSurvivesParkAndRelease", func(t *testing.T) {
		c, s := setup(t)
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, unbounded, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		// 持有者读到的日志不含随后的追加，据此挂起或以 done 释放：追加仍须被看到。
		l := claim(t, s.Queue)
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 1, unbounded, nil, ev("b")); err != nil {
			t.Fatal(err)
		}
		l.HandledThrough = 2 // 挂起不能确认已处理完所有工作。
		if err := s.Queue.Park(ctx, l, c.Now().Add(24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		l = claim(t, s.Queue)
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 2, unbounded, nil, ev("c")); err != nil {
			t.Fatal(err)
		}
		if err := s.Queue.Release(ctx, l, true); err != nil {
			t.Fatal(err)
		}
		claim(t, s.Queue)
	})

	t.Run("ReleaseOnlyConfirmsCoveredEventWakes", func(t *testing.T) {
		const sid = "ses_v1_000_000_seen"
		// 普通唤醒与事件唤醒任意交错时，前者不能被确认掉。
		for _, tc := range []struct {
			name          string
			before, after bool
			through       uint64
			retry         bool
		}{
			{"covered", false, false, 4, false},
			{"notConfirmed", false, false, 0, true},
			{"lateAppend", false, false, 3, true},
			{"ordinaryBefore", true, false, 4, true},
			{"ordinaryAfter", false, true, 4, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, s := setup(t)
				appendBatch := func(seq uint64, events ...*v1.Event) {
					t.Helper()
					if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(sid), seq, unbounded, nil, events...); err != nil {
						t.Fatal(err)
					}
				}
				wake := func() {
					t.Helper()
					if err := s.Queue.Enqueue(ctx, sid, class); err != nil {
						t.Fatal(err)
					}
				}
				appendBatch(0, ev("a"))
				l := claim(t, s.Queue)
				if tc.before {
					wake()
				}
				appendBatch(1, ev("b"))
				appendBatch(2, ev("c"), ev("d"))
				if tc.after {
					wake()
				}
				l.HandledThrough = tc.through
				if err := s.Queue.Release(ctx, l, true); err != nil {
					t.Fatal(err)
				}
				if tc.retry {
					next := claim(t, s.Queue)
					if next.HandledThrough != 0 {
						t.Fatal("confirmation leaked into a new lease")
					}
					if err := s.Queue.Release(ctx, next, true); err != nil {
						t.Fatal(err)
					}
				}
				empty(t, s.Queue)
			})
		}
	})

	t.Run("ExpiredLeaseCannotConfirmNewWork", func(t *testing.T) {
		c, s := setup(t)
		const sid = "ses_v1_000_000_expired"
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(sid), 0, unbounded, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		old := claim(t, s.Queue)
		c.Advance(2 * time.Minute)
		current := claim(t, s.Queue)
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(sid), 1, unbounded, nil, ev("b")); err != nil {
			t.Fatal(err)
		}
		old.HandledThrough = 2
		if err := s.Queue.Release(ctx, old, true); !errors.Is(err, workqueue.ErrLeaseLost) {
			t.Fatalf("expired release: %v", err)
		}
		if err := s.Queue.Release(ctx, current, true); err != nil {
			t.Fatal(err)
		}
		claim(t, s.Queue)
	})

	t.Run("ConcurrentWakeSurvivesConfirmation", func(t *testing.T) {
		_, s := setup(t)
		const sid = "ses_v1_000_000_race"
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(sid), 0, unbounded, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		l := claim(t, s.Queue)
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(sid), 1, unbounded, nil, ev("b")); err != nil {
			t.Fatal(err)
		}
		l.HandledThrough = 2
		// 无论确认先删队列项，还是并发输入先推进序号，都必须留下可领取的工作。
		start := make(chan struct{})
		errs := make(chan error, 3)
		go func() { <-start; errs <- s.Queue.Release(ctx, l, true) }()
		go func() {
			<-start
			_, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly(sid), 2, unbounded, nil, ev("c"))
			errs <- err
		}()
		go func() { <-start; errs <- s.Queue.Enqueue(ctx, sid, class) }()
		close(start)
		for range 3 {
			if err := <-errs; err != nil {
				t.Error(err)
			}
		}
		next := claim(t, s.Queue)
		if next.SessionID != sid {
			t.Fatal("wrong session claimed")
		}
		if err := s.Queue.Release(ctx, next, true); err != nil {
			t.Fatal(err)
		}
		empty(t, s.Queue)
	})

	t.Run("NoResurrectionAfterDelete", func(t *testing.T) {
		_, s := setup(t)
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, unbounded, nil, ev("a")); err != nil {
			t.Fatal(err)
		}
		// 删除：清除日志与队列项之后，基于旧投影的迟到写入冲突，不留下队列项。
		if err := s.Queue.Remove(ctx, "ses_v1_000_000_s"); err != nil {
			t.Fatal(err)
		}
		if err := s.Log.Delete(ctx, "ses_v1_000_000_s"); err != nil {
			t.Fatal(err)
		}
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 1, unbounded, nil, ev("b")); !errors.Is(err, eventlog.ErrConflict) && !errors.Is(err, storage.ErrConflict) {
			t.Fatalf("late append err = %v", err)
		}
		empty(t, s.Queue)
	})

	t.Run("InvalidEventsLeaveQueueUnchanged", func(t *testing.T) {
		_, s := setup(t)
		bad := ev("a")
		bad.GetInputAccepted().ExecId = "\xff" // 非法 UTF-8 无法序列化
		if _, err := appendAndEnqueue(ctx, s.SessionTx, lifecycle.SessionOnly("ses_v1_000_000_s"), 0, unbounded, nil, bad); err == nil {
			t.Fatal("append of unserializable event succeeded")
		}
		empty(t, s.Queue)
	})
}
