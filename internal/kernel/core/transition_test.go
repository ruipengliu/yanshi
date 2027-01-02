package core_test

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
)

func activeSessionState(t *testing.T, now time.Time) (*core.State, *core.Execution) {
	t.Helper()
	st := &core.State{SessionID: "ses_1"}
	events := []*v1.Event{
		{
			Id: "ev1", SessionId: "ses_1", Seq: 1, Time: timestamppb.New(now),
			Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
				BusinessLine: "bl", EndUser: "u1", Target: &v1.TargetRef{TargetId: "t1", Version: "v1"},
			}},
		},
		{
			Id: "ev2", SessionId: "ses_1", Seq: 2, Time: timestamppb.New(now),
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "exec_1", InputId: "in_1",
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}}},
			}},
		},
		{
			Id: "ev3", SessionId: "ses_1", Seq: 3, Time: timestamppb.New(now),
			Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
				ExecId: "exec_1", ExecEpoch: 2, BizVersion: "v1", StartSeq: 2, WorkerId: "w1",
			}},
		},
	}
	for _, e := range events {
		if err := st.Apply(e); err != nil {
			t.Fatalf("Apply(%d): %v", e.Seq, err)
		}
	}
	return st, st.Executions.Get("exec_1")
}

func TestValidateExecutionForProposalGuards(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	st, exec := activeSessionState(t, now)

	valid := &v1.Proposal{
		ProposalId:       "p1",
		ExecId:           exec.ExecID,
		ExecEpoch:        2,
		ExpectedStateRev: 0,
		ConsumedSeq:      3,
	}
	if got, err := core.ValidateExecutionForProposal(st, valid, now); err != nil || got.ExecID != exec.ExecID {
		t.Fatalf("valid proposal rejected: got=%v err=%v", got, err)
	}

	// Stale epoch must fail with ErrConflict (fencing invariant).
	staleEpoch := &v1.Proposal{ProposalId: "p1", ExecId: exec.ExecID, ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: 3}
	if _, err := core.ValidateExecutionForProposal(st, staleEpoch, now); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("stale epoch err = %v, want ErrConflict", err)
	}

	// Stale state_rev must fail with ErrConflict.
	staleRev := &v1.Proposal{ProposalId: "p1", ExecId: exec.ExecID, ExecEpoch: 2, ExpectedStateRev: 1, ConsumedSeq: 3}
	if _, err := core.ValidateExecutionForProposal(st, staleRev, now); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("stale rev err = %v, want ErrConflict", err)
	}

	// Out-of-bounds consumed_seq must fail with ErrConflict.
	futureSeq := &v1.Proposal{ProposalId: "p1", ExecId: exec.ExecID, ExecEpoch: 2, ExpectedStateRev: 0, ConsumedSeq: 4}
	if _, err := core.ValidateExecutionForProposal(st, futureSeq, now); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("future consumed_seq err = %v, want ErrConflict", err)
	}
}

func TestEvaluateBarrierModesAndSupersededRanges(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	st, exec := activeSessionState(t, now)
	// Simulate an unconsumed steering input at seq 4.
	steer := &v1.Event{
		Id: "ev4", SessionId: "ses_1", Seq: 4, Time: timestamppb.New(now),
		Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: "exec_1", InputId: "in_2", Steered: true,
			Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "wait"}}}},
		}},
	}
	if err := st.Apply(steer); err != nil {
		t.Fatal(err)
	}

	// STATE_ONLY + CONTINUE + no intents passes even with unconsumed facts.
	stateOnly := &v1.Proposal{
		ExecId: exec.ExecID, ExecEpoch: 2, ConsumedSeq: 3,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
	}
	if resp := core.EvaluateBarrier(st, exec, stateOnly, []*v1.Event{steer}); resp != nil {
		t.Fatalf("STATE_ONLY unexpectedly conflicted: %+v", resp)
	}

	// NO_UNCONSUMED_CONTROL_FACTS conflicts on InputAccepted.
	ctrlBarrier := &v1.Proposal{
		ExecId: exec.ExecID, ExecEpoch: 2, ConsumedSeq: 3,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
	}
	resp := core.EvaluateBarrier(st, exec, ctrlBarrier, []*v1.Event{steer})
	if resp == nil || resp.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT || len(resp.GetNewFacts()) != 1 {
		t.Fatalf("expected conflict with 1 unconsumed fact, got %+v", resp)
	}

	// Non-control fact passes NO_UNCONSUMED_CONTROL_FACTS when CONTINUE without intents.
	nonCtrl := &v1.Event{
		Id: "ev4", SessionId: "ses_1", Seq: 4, Time: timestamppb.New(now),
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "e1", AdapterId: "output", CapabilityVersion: "1",
			Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "exec_1", ProposalId: "p1", ParamsJson: []byte(`{}`)}},
		}},
	}
	if resp := core.EvaluateBarrier(st, exec, ctrlBarrier, []*v1.Event{nonCtrl}); resp != nil {
		t.Fatalf("non-control fact should not block NO_UNCONSUMED_CONTROL_FACTS: %+v", resp)
	}
}

func TestProposalDigestCanonicalAndDuplicateIntent(t *testing.T) {
	p1 := &v1.Proposal{
		ProposalId: "p1", ExecId: "e1",
		Intents: []*v1.EffectIntent{{IntentId: "i1", ParamsJson: []byte(`{"b":2, "a":1}`)}},
	}
	p2 := &v1.Proposal{
		ProposalId: "p1", ExecId: "e1",
		Intents: []*v1.EffectIntent{{IntentId: "i1", ParamsJson: []byte(`{"a":1,"b":2}`)}},
	}
	d1, err1 := core.ProposalDigest(p1)
	d2, err2 := core.ProposalDigest(p2)
	if err1 != nil || err2 != nil || d1 != d2 {
		t.Fatalf("JCS canonical digests differed: (%q,%v) vs (%q,%v)", d1, err1, d2, err2)
	}

	dup := &v1.Proposal{
		ProposalId: "p1", ExecId: "e1",
		Intents: []*v1.EffectIntent{{IntentId: "i1"}, {IntentId: "i1"}},
	}
	if _, err := core.ProposalDigest(dup); !errors.Is(err, core.ErrInvalid) {
		t.Fatalf("duplicate intent err = %v, want ErrInvalid", err)
	}
}

func TestPlanScheduleCreateIdempotentAndCancel(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	st, _ := activeSessionState(t, now)
	due := now.Add(10 * time.Minute)
	spec := core.ScheduleCreateSpec{
		ScheduleID: "sched_1",
		Input:      []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "ping"}}}},
		DueAt:      due,
		By:         "end_user",
	}
	decision, err := core.PlanScheduleCreate(st, spec, now)
	if err != nil || !decision.Wake || len(decision.Events) != 1 || decision.Events[0].GetEffectDispatched().GetSchedule() == nil {
		t.Fatalf("create = %+v, %v", decision, err)
	}
	e := decision.Events[0]
	e.Id, e.SessionId, e.Seq, e.Time = "ev4", st.SessionID, 4, timestamppb.New(now)
	if err := st.Apply(e); err != nil {
		t.Fatal(err)
	}
	replay, err := core.PlanScheduleCreate(st, spec, due.Add(time.Hour))
	if err != nil || replay.Wake || len(replay.Events) != 0 {
		t.Fatalf("replay = %+v, %v", replay, err)
	}
	if core.DueSchedule(st, spec.ScheduleID, due) != nil {
		t.Fatal("fired while execution active")
	}
	decision, err = core.PlanScheduleCancel(st, spec.ScheduleID, "end_user")
	if err != nil || !decision.Wake || len(decision.Events) != 1 || decision.Events[0].GetEffectCancelRequested().GetEffectId() != core.ScheduleEffectID(spec.ScheduleID) {
		t.Fatalf("cancel = %+v, %v", decision, err)
	}
}

func TestProposalDecisionBindsEvidenceAndWake(t *testing.T) {
	st, exec := activeSessionState(t, time.Unix(1700000000, 0))
	accepted := &v1.ProposalAccepted{ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}
	if d := core.ProposalDecision(st, exec, accepted, nil, nil); d.Wake || len(d.Events) != 1 || len(d.Events[0].GetEnvelope().GetMandatory()) != 0 {
		t.Fatal("unexpected terminal proposal decision")
	}
	approval := &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{EffectId: "effect"}}}
	accepted = &v1.ProposalAccepted{ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, EffectIds: []string{"effect"}}
	d := core.ProposalDecision(st, exec, accepted, []byte("test"), []*v1.Event{approval})
	if !d.Wake || len(d.Events) != 2 || d.Events[0].GetProposalAccepted() != accepted || d.Events[1] != approval {
		t.Fatal("proposal and approval must commit in order and wake together")
	}
	envelope := d.Events[0].GetEnvelope()
	constraints := envelope.GetMandatory()
	if envelope.GetExecId() != exec.ExecID || len(constraints) != 1 || constraints[0].GetKind() != core.EffectDisclosuresConstraint || string(constraints[0].GetValue()) != "test" {
		t.Fatal("lost execution binding or disclosure evidence")
	}
}
