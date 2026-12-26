package session

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// 固定 History 长度，单独测量投影表增长对 Check 的影响。
func cloneFixture(t testing.TB, n int) *State {
	t.Helper()
	st, err := Reduce(build(created(), requested("live"), attempt("live", 1)))
	if err != nil {
		t.Fatal(err)
	}
	st.Schedules = make(map[string]*Schedule, n)
	for i := range n {
		id := fmt.Sprintf("id-%d", i)
		st.setExecution(Execution{ExecID: id, RootExecID: id, Status: ExecutionDone, ExactSnapshot: []byte("snapshot"), EffectIDs: []string{id}})
		track := pendingEffect
		track.ownerID = id
		track.Dispatched = true
		track.Disclosure = []byte(`{"PolicyVersion":"v1","ReceiverID":"peer"}`)
		st.setEffectTrack(id, track)
		st.Schedules[id] = &Schedule{Created: &v2.ScheduleCreated{ScheduleId: id}}
	}
	st.Schedules["id-0"].NextDue = time.Unix(100, 0)
	return st
}

func BenchmarkStateCloneCheck(b *testing.B) {
	for _, n := range []int{1, 256, 1024} {
		b.Run(fmt.Sprintf("%d", n), func(b *testing.B) {
			st := cloneFixture(b, n)
			e := &v2.Event{SessionId: st.SessionID, Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
				ExecId: "live", ProposalId: "p", EffectId: "id-0", ParamsJson: []byte(`{}`),
			}}}
			b.ReportAllocs()
			for b.Loop() {
				if err := st.Check(e); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func cloneProposal() *v2.Event {
	return &v2.Event{
		Envelope: &v2.EventEnvelope{Mandatory: []*v2.MandatoryConstraint{{
			Kind: EffectDisclosuresConstraint, Version: 1, Value: []byte(`{"new":"e30="}`),
		}}},
		Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId: "live", ProposalId: "p", ExecEpoch: 1, StateRev: 1, ConsumedSeq: 3,
			EffectIds: []string{"new"}, ExactSnapshot: []byte("new snapshot"),
		}},
	}
}

func cloneDispatch(id string) *v2.Event {
	return &v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
		EffectId: id, AdapterId: "adapter", CapabilityVersion: "1",
	}}}
}

func cloneToolRequest(id string) *v2.Event {
	return &v2.Event{Id: id, Payload: &v2.Event_StreamToolRequested{StreamToolRequested: &v2.StreamToolRequested{
		StreamId: "stream", Generation: 1, ProviderToolCallId: id, ToolName: "tool",
		Params: []byte("{}"), Provenance: v2.Provenance_PROVENANCE_MODEL_RELAY,
	}}}
}

func applyCloneEvents(t *testing.T, st *State, events ...*v2.Event) {
	t.Helper()
	for _, e := range events {
		e.SessionId, e.Seq = st.SessionID, st.Seq+1
		if err := st.Apply(e); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStateCloneIsolation(t *testing.T) {
	redo := requested("redo")
	redo.GetInputAccepted().RedoOf = "old"
	redo.GetInputAccepted().Input = textBlocks("again")
	approve := &v2.Event{Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{
		ExecId: "live", EffectId: "pending", Deadline: timestamppb.New(time.Unix(100, 0)),
	}}}
	for _, tc := range []struct {
		name   string
		events []*v2.Event
	}{
		{"input", []*v2.Event{requested("another")}},
		{"redo", []*v2.Event{redo}},
		{"proposal", []*v2.Event{cloneProposal()}},
		{"takeover", []*v2.Event{attempt("live", 2)}},
		{"suspend", []*v2.Event{suspended("live", 1)}},
		{"interrupt", []*v2.Event{interrupted("live")}},
		{"dispatch", []*v2.Event{cloneDispatch("pending"), cloneDispatch("untracked")}},
		{"evidence", []*v2.Event{{Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
			EffectId: "id-0", FactId: "fact", OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}}}},
		{"cancel", []*v2.Event{{Envelope: &v2.EventEnvelope{ExecId: "id-0"}, Payload: &v2.Event_EffectCancelRequested{
			EffectCancelRequested: &v2.EffectCancelRequested{EffectId: "id-0"},
		}}}},
		{"approval_request", []*v2.Event{approve}},
		{"approval_decision", []*v2.Event{{Payload: &v2.Event_ApprovalDecided{ApprovalDecided: &v2.ApprovalDecided{
			ExecId: "live", EffectId: "awaiting", Approved: true,
		}}}}},
		{"interaction", []*v2.Event{{Payload: &v2.Event_InteractionResponded{InteractionResponded: &v2.InteractionResponded{
			InteractionId: "i", ResponseId: "answer",
		}}}}},
		{"schedule", []*v2.Event{{Payload: &v2.Event_ScheduleCancelled{ScheduleCancelled: &v2.ScheduleCancelled{
			ScheduleId: "id-0", By: "service",
		}}}}},
		{"stream", []*v2.Event{cloneToolRequest("next"), {Payload: &v2.Event_StreamToolSettled{StreamToolSettled: &v2.StreamToolSettled{
			StreamId: "stream", Generation: 1, ProviderToolCallId: "first",
			Disposition: v2.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS,
		}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := cloneFixture(t, 256)
			parent.setEffectTrack("pending", pendingEffect)
			awaiting := pendingEffect
			awaiting.Approval = &v2.ApprovalRequested{ExecId: "live", EffectId: "awaiting", Deadline: timestamppb.New(time.Unix(100, 0))}
			parent.setEffectTrack("awaiting", awaiting)
			parent.SupersededExecs = map[string]bool{"prior": true}
			parent.ActiveCall = &ActiveCall{ID: "call", streamID: "stream"}
			old := requested("old")
			old.GetInputAccepted().Input = textBlocks("again")
			done := completed("old", 1)
			done.GetProposalAccepted().ConsumedSeq = parent.Seq + 1
			applyCloneEvents(t, parent, old, attempt("old", 1), done, cloneToolRequest("first"))
			before := proto.CloneOf(parent.Snapshot())
			child := parent.Clone()
			applyCloneEvents(t, child, tc.events...)
			if !proto.Equal(parent.Snapshot(), before) {
				t.Fatal("child Apply changed parent")
			}
			// 父方写入时也须与其余只读副本分离。
			sibling := parent.Clone()
			applyCloneEvents(t, parent, tc.events...)
			if !proto.Equal(sibling.Snapshot(), before) || !Equal(parent, child) {
				t.Fatal("parent Apply changed sibling or diverged from child")
			}
		})
	}
}

func TestStateCloneBatchIsolation(t *testing.T) {
	st := cloneFixture(t, 256)
	before := proto.CloneOf(st.Snapshot())
	proposal, dispatch := cloneProposal(), cloneDispatch("new")
	proposal.SessionId, dispatch.SessionId = st.SessionID, st.SessionID
	if err := st.Check(proposal, dispatch); err != nil {
		t.Fatal(err)
	}
	if err := st.Check(proposal, dispatch, proposal); err == nil {
		t.Fatal("Check accepted duplicate proposal")
	}
	if _, _, err := st.prepareCommit(proposal, dispatch, proposal); err == nil {
		t.Fatal("after accepted duplicate proposal")
	}
	if !proto.Equal(st.Snapshot(), before) {
		t.Fatal("trial append changed original projection")
	}
	next, _, err := st.prepareCommit(proposal, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	if string(next.EffectStates.Get("new").Disclosure) != "{}" || !next.EffectStates.Get("new").Dispatched {
		t.Fatal("missing new effect")
	}
	grandchild := next.Clone()
	applyCloneEvents(t, next, cloneDispatch("later"))
	if grandchild.EffectStates.Get("later").Dispatched || !proto.Equal(st.Snapshot(), before) {
		t.Fatal("nested clone leaked a dispatch")
	}
}

func TestStateConcurrentClone(t *testing.T) {
	st := cloneFixture(t, 256)
	before := proto.CloneOf(st.Snapshot())
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			e := cloneProposal()
			e.SessionId = st.SessionID
			if err := st.Check(e); err != nil {
				t.Error(err)
			}
			e.Seq = st.Seq + 1
			if err := st.Clone().Apply(e); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if !proto.Equal(st.Snapshot(), before) {
		t.Fatal("concurrent clone changed original projection")
	}
}

func TestProposalCheckMatchesApply(t *testing.T) {
	base := cloneFixture(t, 8)
	for _, tc := range []struct {
		name   string
		change func(*State, *v2.Event)
		valid  bool
	}{
		{"continue", func(*State, *v2.Event) {}, true},
		{"closed", func(st *State, _ *v2.Event) { st.Closed = &v2.SessionClosed{} }, false},
		{"wrong session", func(_ *State, e *v2.Event) { e.SessionId = "another" }, false},
		{"gap", func(_ *State, e *v2.Event) { e.Seq++ }, false},
		{"wrong epoch", func(_ *State, e *v2.Event) { e.GetProposalAccepted().ExecEpoch++ }, false},
		{"disclosure missing", func(_ *State, e *v2.Event) { e.Envelope.Mandatory[0].Value = []byte("{}") }, false},
		{"wait", func(_ *State, e *v2.Event) {
			m := e.GetProposalAccepted()
			m.ControlKind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
			m.WaitEffectIds = []string{"new"}
		}, true},
		{"unknown effect", func(_ *State, e *v2.Event) {
			m := e.GetProposalAccepted()
			m.ControlKind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
			m.WaitEffectIds = []string{"missing"}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := base.Clone()
			e := cloneProposal()
			e.Seq, e.SessionId = st.Seq+1, st.SessionID
			tc.change(st, e)
			before := proto.CloneOf(st.Snapshot())
			check := st.Check(e)
			if !proto.Equal(st.Snapshot(), before) {
				t.Fatal("Check mutated state")
			}
			apply := st.Apply(e)
			if (check == nil) != tc.valid || (apply == nil) != tc.valid {
				t.Fatalf("check=%v apply=%v", check, apply)
			}
			if apply != nil && !proto.Equal(st.Snapshot(), before) {
				t.Fatal("rejected proposal mutated state")
			}
		})
	}
}

func TestActiveIndexAcrossForkAndRestore(t *testing.T) {
	base, err := Reduce(build(created(), requested("z"), requested("a"), requested("m")))
	if err != nil {
		t.Fatal(err)
	}
	assertHead := func(st *State, want string) {
		t.Helper()
		active := st.Active()
		if want == "" {
			if active != nil || st.HasActiveInputExecution() || len(st.Executions.active) != 0 {
				t.Fatal("expected empty active index")
			}
			return
		}
		if active == nil || active != st.Executions.Get(want) || !active.Active || !st.HasActiveInputExecution() {
			t.Fatalf("active=%v want %s", active, want)
		}
	}
	assertHead(base, "a")
	fork := base.Clone()
	applyCloneEvents(t, fork, interrupted("a"))
	assertHead(fork, "m")
	assertHead(base, "a")
	restored, err := FromSnapshot(fork.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	assertHead(restored, "m")
	applyCloneEvents(t, restored, interrupted("m"))
	assertHead(restored, "z")
	applyCloneEvents(t, restored, interrupted("z"))
	assertHead(restored, "")
	applyCloneEvents(t, restored, requested("b"))
	assertHead(restored, "b")
	assertHead(fork, "m")
	assertHead(base, "a")
}
