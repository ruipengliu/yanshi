package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type hookedWaking struct {
	eventlog.WakingLog
	before func()
	lose   bool
	calls  int
}

func (w *hookedWaking) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, seq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	if hook := w.before; hook != nil {
		w.before = nil
		hook()
	}
	n, err := w.WakingLog.AppendAndEnqueue(ctx, scope, seq, wake, envelopes, events...)
	if err == nil {
		w.calls++
		if w.lose {
			w.lose = false
			return n, errors.New("lost response")
		}
	}
	return n, err
}

func redoFixture(t *testing.T) (*service.Service, string, string) {
	t.Helper()
	s, _, sid := scheduleService(t)
	res, err := s.SubmitWithID(t.Context(), sid, "first", testTextBlocks("活动建议"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Load(t.Context(), sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Store.Commit(t.Context(), st,
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: res.ExecID, ExecEpoch: 1, BizVersion: "v1"}}},
		&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: res.ExecID, ProposalId: "p1", ExecEpoch: 1, StateRev: 1, ConsumedSeq: st.Seq + 1,
			ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
		}}},
	); err != nil {
		t.Fatal(err)
	}
	return s, sid, res.ExecID
}

func TestRedoLostResponseAndDuplicateAfterClose(t *testing.T) {
	s, sid, original := redoFixture(t)
	w := &hookedWaking{WakingLog: s.Store.Waking, lose: true}
	s.Store.Waking = w
	if _, err := s.Redo(t.Context(), sid, "redo-id", original); err == nil {
		t.Fatal("expected lost response")
	}
	retry, err := s.Redo(t.Context(), sid, "redo-id", original)
	if err != nil || !retry.Duplicate || retry.Steered || w.calls != 1 {
		t.Fatalf("retry: %+v %v, wakes %d", retry, err, w.calls)
	}
	st, err := s.Load(t.Context(), sid)
	if err != nil {
		t.Fatal(err)
	}
	if !st.SupersededExecs[original] || st.Active() == nil || st.Active().ExecID != retry.ExecID {
		t.Fatal("redo did not supersede the original execution")
	}
	var origIn, redoIn *v1.InputAccepted
	for _, e := range st.ContextFacts {
		if in := e.GetInputAccepted(); in != nil && !in.GetSteered() {
			if in.GetExecId() == original {
				origIn = in
			}
			if in.GetExecId() == retry.ExecID {
				redoIn = in
			}
		}
	}
	if redoIn.GetRedoOf() != original || !proto.Equal(&v1.InputAccepted{Input: redoIn.GetInput()}, &v1.InputAccepted{Input: origIn.GetInput()}) {
		t.Fatalf("redo input mismatch: orig=%v redo=%v", origIn, redoIn)
	}
	if err := s.Close(t.Context(), sid, "user", "done"); err != nil {
		t.Fatal(err)
	}
	again, err := s.Redo(t.Context(), sid, "redo-id", "stale")
	if err != nil || !again.Duplicate || again.ExecID != retry.ExecID {
		t.Fatalf("duplicate after close: %+v %v", again, err)
	}
}

type redoBackfillFailure struct {
	eventlog.InteractionIndexStore
	err   error
	calls int
}

func (i *redoBackfillFailure) BackfillPage(context.Context, string, uint64, []*v1.Event) error {
	i.calls++
	return i.err
}

func TestRedoReceiptPrecedesInteractionBackfill(t *testing.T) {
	for _, mode := range []string{"unique", "historicalConflict", "newRedo"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			s, sid, original := redoFixture(t)
			const id = "redo-id"
			var first *service.SubmitResult
			var err error
			if mode != "newRedo" {
				first, err = s.Redo(ctx, sid, id, original)
				if err != nil {
					t.Fatal(err)
				}
			}
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "historicalConflict" {
				// 旧写者曾在滑窗外再次接受同一输入键。
				err := s.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
					ExecId: first.ExecID, InputId: id, Steered: true, Input: testTextBlocks("另一条历史接受记录"),
				}}})
				if err != nil {
					t.Fatal(err)
				}
			}
			index := &redoBackfillFailure{InteractionIndexStore: memstore.New(memstore.Options{}).CoreStores().Interactions, err: errors.New("backfill unavailable")}
			s.Interactions = index
			result, err := s.Redo(ctx, sid, id, original)
			wantCalls := 0
			switch mode {
			case "unique":
				if err != nil || result == nil || !result.Duplicate || result.ExecID != first.ExecID || result.Steered {
					t.Fatalf("redo receipt: %+v, %v", result, err)
				}
			case "historicalConflict":
				var reason *service.ReasonError
				if result != nil || !errors.Is(err, service.ErrConflict) ||
					!errors.As(err, &reason) || reason.Reason != "input_accepted_more_than_once" {
					t.Fatalf("historical conflict: %+v, %v", result, err)
				}
			case "newRedo":
				wantCalls = 1
				if result != nil || !errors.Is(err, index.err) {
					t.Fatalf("new redo without watermark: %+v, %v", result, err)
				}
			}
			if index.calls != wantCalls {
				t.Fatalf("backfill called %d times, want %d", index.calls, wantCalls)
			}
			after, err := s.Load(ctx, sid)
			if err != nil || after.Seq != st.Seq {
				t.Fatalf("redo changed the log: %v", err)
			}
		})
	}
}

func TestRedoRechecksEveryDecision(t *testing.T) {
	for _, competitor := range []string{"same-id", "close"} {
		t.Run(competitor, func(t *testing.T) {
			s, sid, original := redoFixture(t)
			var winner *service.SubmitResult
			w := &hookedWaking{WakingLog: s.Store.Waking}
			w.before = func() {
				var err error
				switch competitor {
				case "same-id":
					winner, err = s.Redo(t.Context(), sid, "redo-id", original)
				case "close":
					err = s.Close(t.Context(), sid, "user", "done")
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			s.Store.Waking = w
			res, err := s.Redo(t.Context(), sid, "redo-id", original)
			if competitor == "same-id" {
				if err != nil || !res.Duplicate || res.ExecID != winner.ExecID {
					t.Fatalf("duplicate race: %+v %v", res, err)
				}
			} else if !errors.Is(err, service.ErrConflict) {
				t.Fatalf("stale expected exec accepted: %+v %v", res, err)
			} else {
				var reason *service.ReasonError
				if !errors.As(err, &reason) || reason.Reason != "session_closed" || err.Error() != "conflict: redo: session_closed" {
					t.Fatalf("redo reason: %v, want session_closed", err)
				}
			}
		})
	}
	_ = time.Second
	_ = timestamppb.Now
}

func TestInputRacingRedoBecomesSteer(t *testing.T) {
	s, sid, original := redoFixture(t)
	var winner *service.SubmitResult
	w := &hookedWaking{WakingLog: s.Store.Waking}
	w.before = func() {
		var err error
		winner, err = s.Redo(t.Context(), sid, "redo", original)
		if err != nil {
			t.Fatal(err)
		}
	}
	s.Store.Waking = w
	res, err := s.SubmitWithID(t.Context(), sid, "normal", testTextBlocks("补充说明"))
	if err != nil || !res.Steered || res.ExecID != winner.ExecID {
		t.Fatalf("input race: %+v %v", res, err)
	}
}

func TestClientCannotSubmitRedoOf(t *testing.T) {
	if err := service.CheckClientInput(nil, nil, "old-exec"); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("client redo_of: %v", err)
	}
}
