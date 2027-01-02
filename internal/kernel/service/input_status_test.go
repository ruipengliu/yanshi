package service_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func inputStatusService(t *testing.T) (*service.Service, *clock.Fake, string) {
	t.Helper()
	s, clk, sid := scheduleService(t)
	s.InputAcceptances = memstore.New(memstore.Options{}).CoreStores().InputIndex
	return s, clk, sid
}

func TestInputStatusOutsideDuplicateWindow(t *testing.T) {
	s, _, sid := inputStatusService(t)
	ctx := t.Context()
	first, err := s.SubmitWithID(ctx, sid, "old", testTextBlocks("开始"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Interrupt(ctx, sid, first.ExecID); err != nil {
		t.Fatal(err)
	}
	for i := range 65 {
		sub, err := s.SubmitWithID(ctx, sid, fmt.Sprint(i), testTextBlocks("继续"))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Interrupt(ctx, sid, sub.ExecID); err != nil {
			t.Fatal(err)
		}
	}
	st, err := s.Load(ctx, sid)
	if err != nil || st.Input("old") != nil {
		t.Fatalf("fixture did not evict input: %v", err)
	}
	got, err := s.InputStatus(ctx, sid, "old")
	if err != nil || !got.Found || got.ExecID != first.ExecID || got.ExecStatus != session.ExecutionInterrupted ||
		got.AcceptanceKind != "requested" || got.AcceptedSeq != 2 || got.EventID == "" || got.AsOfSeq != st.Seq {
		t.Fatalf("old input status: %+v, %v", got, err)
	}
	retry, err := s.SubmitWithID(ctx, sid, "old", testTextBlocks("再次提交"))
	if err != nil || retry == nil || !retry.Duplicate || retry.ExecID != first.ExecID {
		t.Fatalf("old input retry: %+v, %v", retry, err)
	}
	// 模拟旧写入者以前在滑窗外再次接受过同键。新服务重放它，并保留公开多接受冲突。
	e := &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
		ExecId: "historically-repeated", InputId: "old", Input: testTextBlocks("历史重复提交"),
	}}}
	if err := s.Store.Commit(ctx, st, e); err != nil {
		t.Fatal(err)
	}
	for _, retry := range []func() error{
		func() error { _, err := s.InputStatus(ctx, sid, "old"); return err },
		func() error { _, err := s.SubmitWithID(ctx, sid, "old", testTextBlocks("再次提交")); return err },
		func() error { _, err := s.Redo(ctx, sid, "old", "anything"); return err },
	} {
		var reason *service.ReasonError
		if err := retry(); !errors.Is(err, service.ErrConflict) || !errors.As(err, &reason) || reason.Reason != "input_accepted_more_than_once" {
			t.Fatalf("duplicate acceptance: %v", err)
		}
	}
}

func TestDelegatedInputReceipt(t *testing.T) {
	ctx := t.Context()
	s, _, parent := scheduleService(t)
	const effectID = "delegate-call"
	sid, err := s.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a",
		Parent: &v1.ParentRef{SessionId: parent, ExecId: "parent-exec", EffectId: effectID},
	})
	if err != nil {
		t.Fatal(err)
	}
	input := testTextBlocks("继续")
	first, err := s.Submit(ctx, sid, input)
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	id := session.DelegatedInputID(effectID)
	for _, duplicate := range []bool{false, true} {
		res, err := s.SubmitDelegated(ctx, sid, id, input)
		if err != nil || res == nil || res.Duplicate != duplicate || !res.Steered || res.ExecID != first.ExecID {
			t.Fatalf("duplicate=%v: %+v, %v", duplicate, res, err)
		}
	}
	after, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if after.DelegatedExecID != first.ExecID || after.Seq != st.Seq+1 {
		t.Fatalf("delegate retry changed seq or projection: seq=%d delegated=%q", after.Seq, after.DelegatedExecID)
	}
	if status, err := s.InputStatus(ctx, sid, id); err != nil || status.Found || status.AsOfSeq != after.Seq {
		t.Fatalf("delegated input became public: %+v, %v", status, err)
	}
}

func TestInputStatusPlatformIDs(t *testing.T) {
	s, clk, sid := inputStatusService(t)
	ctx := t.Context()
	item, err := s.CreateSchedule(ctx, sid, scheduleReq("tick"))
	if err != nil {
		t.Fatal(err)
	}
	due := item.NextDue
	clk.Advance(due.Sub(clk.Now()))
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.FireSchedule(ctx, st, "tick"); err != nil {
		t.Fatal(err)
	}
	checkMissing := func(sid, id string) {
		t.Helper()
		got, err := s.InputStatus(ctx, sid, id)
		if err != nil || got.Found || got.AsOfSeq == 0 {
			t.Fatalf("platform input status: %+v, %v", got, err)
		}
	}
	checkMissing(sid, session.ScheduleInputID("tick", due))
	child, err := s.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a",
		Parent: &v1.ParentRef{SessionId: sid, ExecId: "parent-exec", EffectId: "delegation-call"}})
	if err != nil {
		t.Fatal(err)
	}
	delegationID := session.DelegatedInputID("delegation-call")
	if _, err := s.SubmitDelegated(ctx, child, delegationID, testTextBlocks("委托")); err != nil {
		t.Fatal(err)
	}
	checkMissing(child, delegationID)
	if _, err := s.SubmitWithID(ctx, sid, delegationID, testTextBlocks("普通插话")); err != nil {
		t.Fatal(err)
	}
	if got, err := s.InputStatus(ctx, sid, delegationID); err != nil || !got.Found || got.AcceptanceKind != "steered" {
		t.Fatalf("client input with the same prefix: %+v, %v", got, err)
	}
}

type inputStatusReadHook struct {
	eventlog.Log
	afterRead func(after uint64, limit int)
}

func (l inputStatusReadHook) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	events, err := l.Log.Read(ctx, sid, after, limit)
	l.afterRead(after, limit)
	return events, err
}

type backfillDeletionCheck struct {
	lifecycle.Deletions
	recheckErr error
}

func (d *backfillDeletionCheck) Get(ctx context.Context, sid string) (*lifecycle.Tombstone, error) {
	if err := d.recheckErr; err != nil {
		d.recheckErr = nil
		return nil, err
	}
	return d.Deletions.Get(ctx, sid)
}

type inputIndexDeleteError struct {
	storage.InputIndexStore
	err error
}

func (s inputIndexDeleteError) DeleteSession(ctx context.Context, sid string) error {
	return errors.Join(s.InputIndexStore.DeleteSession(ctx, sid), s.err)
}

func TestInputStatusWithdrawsBackfillOnRecheckFailure(t *testing.T) {
	ctx := t.Context()
	s, _, sid := inputStatusService(t)
	if _, err := s.SubmitWithID(ctx, sid, "input", testTextBlocks("开始")); err != nil {
		t.Fatal(err)
	}
	recheckErr, cleanupErr := errors.New("tombstone unavailable"), errors.New("cleanup response lost")
	deletions := &backfillDeletionCheck{Deletions: memstore.New(memstore.Options{}).CoreStores().Deletions}
	s.Deletions = deletions
	s.InputAcceptances = inputIndexDeleteError{InputIndexStore: memstore.New(memstore.Options{}).CoreStores().InputIndex, err: cleanupErr}
	log := s.Store.Log
	s.Store.Log = inputStatusReadHook{Log: log, afterRead: func(_ uint64, limit int) {
		if limit > 0 {
			deletions.recheckErr = recheckErr
		}
	}}
	if got, err := s.InputStatus(ctx, sid, "input"); got.Found || !errors.Is(err, recheckErr) || !errors.Is(err, cleanupErr) {
		t.Fatalf("failed recheck: %+v, %v", got, err)
	}
	if has, err := s.InputAcceptances.HasSession(ctx, sid); has || err != nil {
		t.Fatalf("failed recheck left index rows: %v, %v", has, err)
	}
	s.Store.Log = log
	if got, err := s.InputStatus(ctx, sid, "input"); !got.Found || err != nil {
		t.Fatalf("retry did not rebuild index: %+v, %v", got, err)
	}
}

func TestInputStatusReadRaces(t *testing.T) {
	for _, deleteDuringScan := range []bool{false, true} {
		t.Run(fmt.Sprint(deleteDuringScan), func(t *testing.T) {
			s, clk, sid := inputStatusService(t)
			ctx := t.Context()
			s.Deletions = memstore.New(memstore.Options{}).CoreStores().Deletions
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			log := s.Store.Log
			s.Store.Log = inputStatusReadHook{Log: log, afterRead: func(after uint64, limit int) {
				if after != 0 || limit <= 0 {
					return
				}
				if deleteDuringScan {
					if _, err := s.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl", RequestedAt: clk.Now()}); err != nil {
						t.Fatal(err)
					}
					if err := log.Delete(ctx, sid); err != nil {
						t.Fatal(err)
					}
					return
				}
				e := &v1.Event{Id: "late", Time: timestamppb.New(clk.Now()), Payload: &v1.Event_InputAccepted{
					InputAccepted: &v1.InputAccepted{ExecId: "late-exec", InputId: "late", Input: testTextBlocks("新输入")}}}
				if _, err := s.Store.SessionTx.Transact(ctx, lifecycle.SessionOnly(sid), func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
					return storage.SessionCommit{ExpectedSeq: st.Seq, Events: []*v1.Event{e}}, nil
				}); err != nil {
					t.Fatal(err)
				}
			}}
			got, err := s.InputStatus(ctx, sid, "late")
			if deleteDuringScan {
				if !errors.Is(err, service.ErrNotFound) {
					t.Fatalf("deleted during scan: %+v, %v", got, err)
				}
				if _, err := s.InputStatus(ctx, sid, "late"); !errors.Is(err, service.ErrNotFound) {
					t.Fatalf("deleted before lookup: %v", err)
				}
				if has, err := s.InputAcceptances.HasSession(ctx, sid); has || err != nil {
					t.Fatalf("backfill revived deleted session: %v, %v", has, err)
				}
			} else if err != nil || got.Found || got.AsOfSeq != st.Seq {
				t.Fatalf("read past projection: %+v, %v", got, err)
			}
		})
	}
}

// 用执行与效果事件构造历史，再用独立的归约函数核对每个读取上界。
func TestInputStatusReplayAgreement(t *testing.T) {
	for _, finish := range []string{"finish", "failed", "suspend"} {
		t.Run(finish, func(t *testing.T) {
			s, _, sid := inputStatusService(t)
			ctx := t.Context()
			sub, err := s.SubmitWithID(ctx, sid, "start", testTextBlocks("开始"))
			if err != nil {
				t.Fatal(err)
			}
			execID := sub.ExecID
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			commit := func(events ...*v1.Event) {
				t.Helper()
				if err := s.Store.Commit(ctx, st, events...); err != nil {
					t.Fatal(err)
				}
			}
			started := func(epoch uint64) *v1.Event {
				return &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
					ExecId: execID, ExecEpoch: epoch, BizVersion: "v1",
				}}}
			}
			dispatched := func(id string) *v1.Event {
				return &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
					EffectId: id, AdapterId: "adapter", CapabilityVersion: "1",
				}}}
			}
			evidence := func(id string, outcome v1.OutcomeKnowledge) *v1.Event {
				return &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
					EffectId: id, FactId: "fact-" + id + "-" + outcome.String(), OutcomeKnowledge: outcome,
					CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
				}}}
			}
			check := func(id string, want service.InputEffectEvidence, status session.ExecutionStatus, epoch uint64) {
				t.Helper()
				got, err := s.InputStatus(ctx, sid, id)
				if err != nil || !got.Found || got.Effects != want || got.ExecStatus != status || got.ExecEpoch != epoch {
					t.Fatalf("status for %s: %+v, %v", id, got, err)
				}
				events, err := s.Store.Log.Read(ctx, sid, 0, int(got.AsOfSeq))
				if err != nil || uint64(len(events)) != got.AsOfSeq {
					t.Fatalf("reference read: %d, %v", len(events), err)
				}
				if ref := referenceInputStatus(t, events, id); !reflect.DeepEqual(got, ref) {
					t.Fatalf("query: %+v\nreference: %+v", got, ref)
				}
			}
			check("start", service.InputEffectEvidence{}, session.ExecutionRunning, 0)
			commit(
				started(1),
				dispatched("bad"), evidence("bad", v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED),
				dispatched("pending"),
				&v1.Event{Payload: &v1.Event_ExecutionSuspended{ExecutionSuspended: &v1.ExecutionSuspended{ExecId: execID, ExecEpoch: 1, Reason: "waiting"}}},
			)
			steer, err := s.SubmitWithID(ctx, sid, "steer", testTextBlocks("插话"))
			if err != nil || !steer.Steered {
				t.Fatalf("steer: %+v, %v", steer, err)
			}
			effects := service.InputEffectEvidence{FailedConfirmed: 1, DispatchedPending: 1}
			check("steer", effects, session.ExecutionWaiting, 1)
			if finish == "suspend" {
				return
			}
			if err := s.Store.Sync(ctx, st); err != nil {
				t.Fatal(err)
			}
			commit(started(2))
			effects.ResumesWithPendingEffects = 1
			if finish == "finish" {
				commit(
					evidence("pending", v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN),
				)
				effects.DispatchedPending = 0
				effects.OutcomeUnknown = 1
				check("steer", effects, session.ExecutionRunning, 2)
				commit(
					evidence("pending", v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED),
					&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
						ExecId: execID, ProposalId: "done", ExecEpoch: 2, StateRev: 1, ConsumedSeq: st.Seq + 1,
						ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
					}}},
				)
				effects.OutcomeUnknown = 0
				effects.Succeeded = 1
				check("steer", effects, session.ExecutionDone, 2)
				commit(
					evidence("pending", v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW),
				)
				effects.Succeeded = 0
				effects.ConflictedReview = 1
				check("steer", effects, session.ExecutionDone, 2)
			} else {
				commit(&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
					ExecId: execID, ProposalId: "fail", ExecEpoch: 2, StateRev: 1, ConsumedSeq: st.Seq,
					ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, FailureCode: "err",
				}}})
				check("start", effects, session.ExecutionFailed, 2)
			}
		})
	}
}

func referenceInputStatus(t *testing.T, events []*v1.Event, inputID string) service.InputStatus {
	t.Helper()
	st, err := session.Reduce(events)
	if err != nil {
		t.Fatal(err)
	}
	out := service.InputStatus{AsOfSeq: st.Seq}
	ref := st.Input(inputID)
	if ref == nil {
		return out
	}
	exec := st.Executions.Get(ref.ExecID)
	out.Found, out.InputID, out.ExecID = true, inputID, ref.ExecID
	out.ExecStatus, out.ExecEpoch = exec.Status, exec.ExecEpoch
	for i, e := range events {
		if in := e.GetInputAccepted(); in != nil && in.GetInputId() == inputID {
			out.EventID, out.AcceptedSeq = e.GetId(), e.GetSeq()
			out.AcceptanceKind = "requested"
			if ref.Steered {
				out.AcceptanceKind = "steered"
				suffix := referenceInputEvidence(events[i+1:])
				out.SinceAcceptance = &suffix
			}
			break
		}
	}
	out.Effects = referenceInputEvidence(events).Effects
	return out
}

func referenceInputEvidence(events []*v1.Event) service.InputAcceptanceEvidence {
	var out service.InputAcceptanceEvidence
	states := map[string]v1.OutcomeKnowledge{}
	var epoch uint64
	var suspended bool
	recount := func() {
		var pending, succeeded, failed, unknown, conflicted int
		for _, k := range states {
			switch k {
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING:
				pending++
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:
				succeeded++
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED:
				failed++
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
				unknown++
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
				conflicted++
			}
		}
		out.Effects.DispatchedPending = pending
		out.Effects.Succeeded = succeeded
		out.Effects.FailedConfirmed = failed
		out.Effects.OutcomeUnknown = unknown
		out.Effects.ConflictedReview = conflicted
	}
	for _, e := range events {
		switch p := e.GetPayload().(type) {
		case *v1.Event_ExecutionSuspended:
			if epoch != 0 && (p.ExecutionSuspended.GetExecEpoch() == 0 || p.ExecutionSuspended.GetExecEpoch() == epoch) {
				suspended = true
			}
		case *v1.Event_ExecutionStarted:
			ep := p.ExecutionStarted.GetExecEpoch()
			if epoch > 0 && ep > epoch {
				if !suspended {
					out.AttemptsWithoutPriorSuspend++
				}
				for _, k := range states {
					if k == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
						out.Effects.ResumesWithPendingEffects++
						break
					}
				}
			}
			if ep > epoch {
				epoch, suspended = ep, false
			}
		case *v1.Event_EffectDispatched:
			if p.EffectDispatched.GetSchedule() != nil {
				continue
			}
			id := p.EffectDispatched.GetEffectId()
			if _, seen := states[id]; !seen {
				states[id] = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING
				recount()
			}
		case *v1.Event_EffectCancelRequested:
			m := p.EffectCancelRequested
			if m.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT {
				if _, seen := states[m.GetEffectId()]; !seen {
					states[m.GetEffectId()] = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED
					recount()
				}
			}
		case *v1.Event_EffectEvidenceRecorded:
			m := p.EffectEvidenceRecorded
			if k := m.GetOutcomeKnowledge(); k != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED {
				if _, ok := states[m.GetEffectId()]; ok {
					states[m.GetEffectId()] = k
					recount()
				}
			}
		}
	}
	return out
}

func TestInputStatusLongHistory(t *testing.T) {
	s, _, sid := inputStatusService(t)
	ctx := t.Context()
	first, err := s.SubmitWithID(ctx, sid, "first", testTextBlocks("开始"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Interrupt(ctx, sid, first.ExecID); err != nil {
		t.Fatal(err)
	}
	next, err := s.SubmitWithID(ctx, sid, "next", testTextBlocks("继续"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	events := make([]*v1.Event, 5001)
	for i := range events {
		events[i] = &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: next.ExecID, Steered: true}}}
	}
	if err := s.Store.Commit(ctx, st, events...); err != nil {
		t.Fatal(err)
	}

	s.InputAcceptances = memstore.New(memstore.Options{}).CoreStores().InputIndex
	log := s.Store.Log
	reads := 0
	s.Store.Log = inputStatusReadHook{Log: log, afterRead: func(_ uint64, limit int) {
		if limit > 0 {
			reads++
		}
	}}
	s.DisableInputBackfill = true
	if got, err := s.InputStatus(ctx, sid, "missing"); !errors.Is(err, service.ErrInputIndexNotReady) || got.Found || reads != 0 {
		t.Fatalf("cold disabled: %+v, %v, %d reads", got, err, reads)
	}
	s.DisableInputBackfill = false
	if got, err := s.InputStatus(ctx, sid, "first"); err != nil || !got.Found || got.ExecID != first.ExecID || got.AsOfSeq != st.Seq || reads <= 1 {
		t.Fatalf("cold backfill: %+v, %v, %d reads", got, err, reads)
	}
	s.DisableInputBackfill = true
	reads = 0
	s.Store.Log = inputStatusReadHook{Log: log, afterRead: func(after uint64, limit int) {
		if limit > 0 {
			if after != 1 {
				t.Fatalf("evidence read starts after %d, want 1", after)
			}
			reads++
		}
	}}
	if got, err := s.InputStatus(ctx, sid, "missing"); err != nil || got.Found || got.AsOfSeq != st.Seq || reads != 0 {
		t.Fatalf("warm miss: %+v, %v, %d reads", got, err, reads)
	}
	if got, err := s.InputStatus(ctx, sid, "first"); err != nil || !got.Found || got.ExecID != first.ExecID || reads != 1 {
		t.Fatalf("warm hit: %+v, %v, %d reads", got, err, reads)
	}
}
