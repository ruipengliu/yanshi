package session

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
)

func created() *v1.Event {
	return &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "a", Version: "1"},
	}}}
}
func requested(exec string) *v1.Event {
	return &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: exec}}}
}
func steered(exec string) *v1.Event {
	return &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: exec, Steered: true}}}
}
func attempt(exec string, epoch uint64) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: exec, BizVersion: "1", ExecEpoch: epoch}}}
}
func completed(exec string, epoch uint64) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
		ExecId: exec, ExecEpoch: epoch, ProposalId: "p_done", StateRev: 1, ConsumedSeq: 1,
		ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
	}}}
}
func failed(exec string, epoch uint64) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
		ExecId: exec, ExecEpoch: epoch, ProposalId: "p_fail", StateRev: 1, ConsumedSeq: 1,
		ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, FailureCode: "failed",
	}}}
}
func interrupted(exec string) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: exec}}}
}
func suspended(exec string, epoch uint64) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ExecutionSuspended{ExecutionSuspended: &v1.ExecutionSuspended{
		ExecId: exec, ExecEpoch: epoch, Reason: "wait", Until: timestamppb.New(time.Unix(2000, 0)),
	}}}
}
func closed() *v1.Event {
	return &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}
}
func build(events ...*v1.Event) []*v1.Event {
	for i, e := range events {
		e.SessionId, e.Seq = "ses_v1_000_000_s", uint64(i+1)
	}
	return events
}

func TestHappyPathWithEffectAndTakeover(t *testing.T) {
	st, err := Reduce(build(
		created(),
		requested("r1"),
		attempt("r1", 1),
		&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 2, EffectIds: []string{"c1"},
			ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, WaitEffectIds: []string{"c1"},
		}}},
		&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: "c1", AdapterId: "node", CapabilityVersion: "v1"}}},
		steered("r1"),
		attempt("r1", 2), // 接管
		&v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: "c1", FactId: "f1", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED}}},
		&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 2, ProposalId: "p2", StateRev: 2, ConsumedSeq: 8,
			ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
		}}},
		requested("r2"),
	))
	if err != nil {
		t.Fatal(err)
	}
	r1 := st.Executions.Get("r1")
	if r1 == nil || r1.Status != ExecutionDone || r1.ExecEpoch != 2 || r1.StateRev != 2 {
		t.Fatalf("r1 = %+v", r1)
	}
	if st.EffectStates.Get("c1").OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
		t.Fatalf("effect = %+v", st.EffectStates.Get("c1"))
	}
	if a := st.Active(); a == nil || a.ExecID != "r2" || a.Status != ExecutionRunning {
		t.Fatalf("active = %+v", a)
	}
}

func TestRejectsInvalidTransitions(t *testing.T) {
	base := []*v1.Event{created(), requested("r1"), attempt("r1", 1)}
	cases := map[string]struct {
		tail []*v1.Event
		want string
	}{
		"stale epoch":         {[]*v1.Event{attempt("r1", 2), completed("r1", 1)}, "exec_epoch"},
		"steered on terminal": {[]*v1.Event{interrupted("r1"), steered("r1")}, "active execution"},
		"duplicate exec":      {[]*v1.Event{requested("r1")}, "duplicate execution"},
		"duplicate created":   {[]*v1.Event{created()}, "duplicate"},
		"undispatched evid":   {[]*v1.Event{{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: "x", FactId: "f"}}}}, "undispatched"},
		"unknown cancel":      {[]*v1.Event{{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: "x"}}}}, "unknown effect"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			events := build(append(append([]*v1.Event{}, base...), c.tail...)...)
			if _, err := Reduce(events); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want containing %q", err, c.want)
			}
		})
	}
}

func TestFirstEventMustBeCreated(t *testing.T) {
	if _, err := Reduce(build(requested("r1"))); err == nil {
		t.Fatal("accepted non-SessionCreated as first event")
	}
}

func TestSessionClosedIsTerminal(t *testing.T) {
	st, err := Reduce(build(created(), closed()))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Apply(&v1.Event{SessionId: st.SessionID, Seq: st.Seq + 1, Payload: requested("r1").GetPayload()}); err == nil {
		t.Fatal("closed session accepted input")
	}
}

func TestWorkClass(t *testing.T) {
	st, err := Reduce(build(created()))
	if err != nil {
		t.Fatal(err)
	}
	if got := st.WorkClass(); got != (workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}) {
		t.Fatalf("idle class = %+v, want Interactive", got)
	}
	st, err = Reduce(build(created(), requested("r1"), attempt("r1", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if got := st.WorkClass(); got != (workqueue.Class{BusinessLine: "bl", Priority: workqueue.Interactive}) {
		t.Fatalf("short active class = %+v, want Interactive", got)
	}
	evts := []*v1.Event{created(), requested("r1"), attempt("r1", 1)}
	for rev := uint64(1); rev <= workqueue.LongRunTurns; rev++ {
		var effs []string
		if rev == workqueue.LongRunTurns {
			effs = []string{"eff-1"}
		}
		evts = append(evts, &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 1, ProposalId: fmt.Sprintf("p%d", rev),
			StateRev: rev, ConsumedSeq: 2, EffectIds: effs,
			ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
		}}})
	}
	st, err = Reduce(build(evts...))
	if err != nil {
		t.Fatal(err)
	}
	if got := st.WorkClass(); got != (workqueue.Class{BusinessLine: "bl", Priority: workqueue.Background}) {
		t.Fatalf("long active class = %+v, want Background", got)
	}
	evts = append(evts,
		&v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
			ExecId: "r1", EffectId: "eff-1", Deadline: timestamppb.New(time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC)),
		}}},
		&v1.Event{Payload: &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{
			ExecId: "r1", EffectId: "eff-1", Approved: true, By: "user",
		}}},
	)
	st, err = Reduce(build(evts...))
	if err != nil {
		t.Fatal(err)
	}
	if got := st.WorkClass(); got != (workqueue.Class{BusinessLine: "bl", Priority: workqueue.Resumed}) {
		t.Fatalf("resumed long active class = %+v, want Resumed", got)
	}
}

func TestCheckProposalMatchesReplayWithoutMutation(t *testing.T) {
	st, err := Reduce(build(created(), requested("r"), attempt("r", 1)))
	if err != nil {
		t.Fatal(err)
	}
	before := st.Snapshot()
	for _, tc := range []struct {
		name   string
		change func(*v1.Event)
	}{
		{"done", func(*v1.Event) {}},
		{"epoch", func(e *v1.Event) { e.GetProposalAccepted().ExecEpoch++ }},
		{"foreign", func(e *v1.Event) { e.SessionId = "other" }},
		{"gap", func(e *v1.Event) { e.Seq = st.Seq + 2 }},
		{"duplicate", func(e *v1.Event) { e.GetProposalAccepted().EffectIds = []string{"a", "a"} }},
		{"waiting", func(e *v1.Event) {
			p := e.GetProposalAccepted()
			p.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
			p.EffectIds = []string{"a"}
			p.WaitEffectIds = []string{"a"}
		}},
		{"disclosure", func(e *v1.Event) {
			e.Envelope = &v1.EventEnvelope{Mandatory: []*v1.MandatoryConstraint{{Kind: EffectDisclosuresConstraint, Version: 1, Value: []byte("invalid")}}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := completed("r", 1)
			e.SessionId = st.SessionID
			tc.change(e)
			got := st.Check(e)
			_, want := st.preview([]*v1.Event{e}, nil)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("check=%v, replay=%v", got, want)
			}
			if !proto.Equal(before, st.Snapshot()) {
				t.Fatal("validation mutated session")
			}
		})
	}
}
