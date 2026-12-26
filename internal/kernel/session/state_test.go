package session

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
)

func created() *v2.Event {
	return &v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
		BusinessLine: "bl", EndUser: "u", Target: &v2.TargetRef{TargetId: "a", Version: "1"},
	}}}
}
func requested(exec string) *v2.Event {
	return &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: exec}}}
}
func steered(exec string) *v2.Event {
	return &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: exec, Steered: true}}}
}
func attempt(exec string, epoch uint64) *v2.Event {
	return &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: exec, BizVersion: "1", ExecEpoch: epoch}}}
}
func completed(exec string, epoch uint64) *v2.Event {
	return &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
		ExecId: exec, ExecEpoch: epoch, ProposalId: "p_done", StateRev: 1, ConsumedSeq: 1,
		ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
	}}}
}
func failed(exec string, epoch uint64) *v2.Event {
	return &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
		ExecId: exec, ExecEpoch: epoch, ProposalId: "p_fail", StateRev: 1, ConsumedSeq: 1,
		ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, FailureCode: "failed",
	}}}
}
func interrupted(exec string) *v2.Event {
	return &v2.Event{Payload: &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: exec}}}
}
func suspended(exec string, epoch uint64) *v2.Event {
	return &v2.Event{Payload: &v2.Event_ExecutionSuspended{ExecutionSuspended: &v2.ExecutionSuspended{
		ExecId: exec, ExecEpoch: epoch, Reason: "wait", Until: timestamppb.New(time.Unix(2000, 0)),
	}}}
}
func closed() *v2.Event {
	return &v2.Event{Payload: &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{By: "user"}}}
}
func build(events ...*v2.Event) []*v2.Event {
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
		&v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 2, EffectIds: []string{"c1"},
			ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, WaitEffectIds: []string{"c1"},
		}}},
		&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{EffectId: "c1", AdapterId: "node", CapabilityVersion: "v1"}}},
		steered("r1"),
		attempt("r1", 2), // 接管
		&v2.Event{Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{EffectId: "c1", FactId: "f1", OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED}}},
		&v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 2, ProposalId: "p2", StateRev: 2, ConsumedSeq: 8,
			ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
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
	if st.EffectStates.Get("c1").OutcomeKnowledge != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
		t.Fatalf("effect = %+v", st.EffectStates.Get("c1"))
	}
	if a := st.Active(); a == nil || a.ExecID != "r2" || a.Status != ExecutionRunning {
		t.Fatalf("active = %+v", a)
	}
}

func TestRejectsInvalidTransitions(t *testing.T) {
	base := []*v2.Event{created(), requested("r1"), attempt("r1", 1)}
	cases := map[string]struct {
		tail []*v2.Event
		want string
	}{
		"stale epoch":         {[]*v2.Event{attempt("r1", 2), completed("r1", 1)}, "exec_epoch"},
		"steered on terminal": {[]*v2.Event{interrupted("r1"), steered("r1")}, "active execution"},
		"duplicate exec":      {[]*v2.Event{requested("r1")}, "duplicate execution"},
		"duplicate created":   {[]*v2.Event{created()}, "duplicate"},
		"undispatched evid":   {[]*v2.Event{{Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{EffectId: "x", FactId: "f"}}}}, "undispatched"},
		"unknown cancel":      {[]*v2.Event{{Payload: &v2.Event_EffectCancelRequested{EffectCancelRequested: &v2.EffectCancelRequested{EffectId: "x"}}}}, "unknown effect"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			events := build(append(append([]*v2.Event{}, base...), c.tail...)...)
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
	if err := st.Apply(&v2.Event{SessionId: st.SessionID, Seq: st.Seq + 1, Payload: requested("r1").GetPayload()}); err == nil {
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
	evts := []*v2.Event{created(), requested("r1"), attempt("r1", 1)}
	for rev := uint64(1); rev <= workqueue.LongRunTurns; rev++ {
		var effs []string
		if rev == workqueue.LongRunTurns {
			effs = []string{"eff-1"}
		}
		evts = append(evts, &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 1, ProposalId: fmt.Sprintf("p%d", rev),
			StateRev: rev, ConsumedSeq: 2, EffectIds: effs,
			ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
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
		&v2.Event{Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{
			ExecId: "r1", EffectId: "eff-1", Deadline: timestamppb.New(time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC)),
		}}},
		&v2.Event{Payload: &v2.Event_ApprovalDecided{ApprovalDecided: &v2.ApprovalDecided{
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
		change func(*v2.Event)
	}{
		{"done", func(*v2.Event) {}},
		{"epoch", func(e *v2.Event) { e.GetProposalAccepted().ExecEpoch++ }},
		{"foreign", func(e *v2.Event) { e.SessionId = "other" }},
		{"gap", func(e *v2.Event) { e.Seq = st.Seq + 2 }},
		{"duplicate", func(e *v2.Event) { e.GetProposalAccepted().EffectIds = []string{"a", "a"} }},
		{"waiting", func(e *v2.Event) {
			p := e.GetProposalAccepted()
			p.ControlKind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
			p.EffectIds = []string{"a"}
			p.WaitEffectIds = []string{"a"}
		}},
		{"disclosure", func(e *v2.Event) {
			e.Envelope = &v2.EventEnvelope{Mandatory: []*v2.MandatoryConstraint{{Kind: EffectDisclosuresConstraint, Version: 1, Value: []byte("invalid")}}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := completed("r", 1)
			e.SessionId = st.SessionID
			tc.change(e)
			got := st.Check(e)
			_, want := st.preview([]*v2.Event{e}, nil)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("check=%v, replay=%v", got, want)
			}
			if !proto.Equal(before, st.Snapshot()) {
				t.Fatal("validation mutated session")
			}
		})
	}
}
