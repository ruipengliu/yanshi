package session

import (
	"slices"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestEffectBranchesAndLateReceipt(t *testing.T) {
	base := cloneFixture(t, 256)
	applyCloneEvents(t, base, cloneProposal())
	before, after := base.Clone(), base.Clone()
	cancel := func() *v1.Event {
		return &v1.Event{Envelope: &v1.EventEnvelope{ExecId: "live"}, Payload: &v1.Event_EffectCancelRequested{
			EffectCancelRequested: &v1.EffectCancelRequested{EffectId: "new"},
		}}
	}
	applyCloneEvents(t, before, cancel())
	applyCloneEvents(t, after, cloneDispatch("new"), cancel())
	late := after.Clone()
	applyCloneEvents(t, late, &v1.Event{Envelope: &v1.EventEnvelope{ExecId: "live"}, Payload: &v1.Event_EffectEvidenceRecorded{
		EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "new", FactId: "late", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		},
	}})
	for _, tc := range []struct {
		st         *State
		dispatched bool
		cancel     v1.CancelDisposition
		outcome    v1.OutcomeKnowledge
	}{
		{base, false, v1.CancelDisposition_CANCEL_DISPOSITION_NONE, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING},
		{before, false, v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED},
		{after, true, v1.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING},
		{late, true, v1.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED, v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED},
	} {
		tr := tc.st.EffectStates.Get("new")
		if tr.Dispatched != tc.dispatched || tr.CancelDisposition != tc.cancel || tr.OutcomeKnowledge != tc.outcome || string(tr.disclosure) != "{}" {
			t.Fatalf("wrong branch state for %v/%v", tc.cancel, tc.outcome)
		}
		restored, err := FromSnapshot(tc.st.Snapshot())
		if err != nil || !Equal(restored, tc.st) {
			t.Fatalf("snapshot round trip for %v/%v: %v", tc.cancel, tc.outcome, err)
		}
	}
	if err := before.Check(cloneDispatch("new")); err == nil {
		t.Fatal("dispatch allowed after cancellation")
	}
}

func TestSnapshotRejectsBrokenProjectionKeys(t *testing.T) {
	for name, corrupt := range map[string]func(*v1.SessionSnapshot){
		"empty execution":     func(s *v1.SessionSnapshot) { s.Executions[0].ExecId = "" },
		"duplicate execution": func(s *v1.SessionSnapshot) { s.Executions = append(s.Executions, s.Executions[0]) },
		"empty effect":        func(s *v1.SessionSnapshot) { s.EffectStates[0].EffectId = "" },
		"duplicate effect":    func(s *v1.SessionSnapshot) { s.EffectStates = append(s.EffectStates, s.EffectStates[0]) },
		"duplicate dispatch":  func(s *v1.SessionSnapshot) { s.DispatchedEffects = append(s.DispatchedEffects, "id-0") },
		"unknown dispatch":    func(s *v1.SessionSnapshot) { s.DispatchedEffects = append(s.DispatchedEffects, "unknown") },
		"unknown disclosure":  func(s *v1.SessionSnapshot) { s.EffectDisclosures["unknown"] = []byte("{}") },
		"unknown effect":      func(s *v1.SessionSnapshot) { s.Executions[0].EffectIds = []string{"unknown"} },
		"unknown wait":        func(s *v1.SessionSnapshot) { s.Executions[0].WaitEffectIds = []string{"unknown"} },
		"duplicate owner":     func(s *v1.SessionSnapshot) { s.Executions[1].EffectIds = s.Executions[0].EffectIds },
	} {
		t.Run(name, func(t *testing.T) {
			snap := cloneFixture(t, 3).Snapshot()
			corrupt(snap)
			if restored, err := FromSnapshot(snap); err == nil || restored != nil {
				t.Fatal("corrupt snapshot accepted")
			}
		})
	}
}

func TestProjectionIndexStableIteration(t *testing.T) {
	latest := time.Unix(100, 0)
	records := []Execution{{ExecID: "c"}, {ExecID: "b", RequestedAt: latest}, {ExecID: "a", RequestedAt: time.Unix(50, 0)}}
	st := &State{Executions: NewExecutionIndex(records...)}
	records[1].ExecID = "overwritten"
	if st.Executions.LastRequestedAt() != latest || st.Executions.Get("b").ExecID != "b" {
		t.Fatal("index retained mutable input or lost latest time")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				var ids []string
				for id, e := range st.Executions.All {
					child := st.Clone()
					child.setExecution(Execution{ExecID: "d"})
					if child.Executions.Get(id) != e || st.Executions.Len() != 3 {
						t.Error("iterator observed another branch")
						return
					}
					ids = append(ids, id)
					if id == "b" {
						break
					}
				}
				if !slices.Equal(ids, []string{"a", "b"}) {
					t.Error("iteration must be sorted and stop at break")
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestDoneWorkTracksOnlyOutstandingEffects(t *testing.T) {
	st, err := Reduce(build(created()))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"z", "b", "a"} {
		e := completed(id, 1)
		e.GetProposalAccepted().ConsumedSeq = st.Seq + 2
		e.GetProposalAccepted().EffectIds = []string{id}
		applyCloneEvents(t, st, requested(id), attempt(id, 1), e)
	}
	id := func(e *Execution) string {
		if e == nil {
			return ""
		}
		return e.ExecID
	}
	check := func(st *State, wantPending, wantFailed string) {
		t.Helper()
		restored, err := FromSnapshot(st.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		for _, current := range []*State{st, restored} {
			pending, failed := current.DoneWork()
			if id(pending) != wantPending || id(failed) != wantFailed {
				t.Fatalf("done work = %q/%q, want %q/%q", id(pending), id(failed), wantPending, wantFailed)
			}
		}
	}
	receipt := func(id string, outcome v1.OutcomeKnowledge) *v1.Event {
		return &v1.Event{Envelope: &v1.EventEnvelope{ExecId: "unrelated"}, Payload: &v1.Event_EffectEvidenceRecorded{
			EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: id, FactId: "fact", OutcomeKnowledge: outcome},
		}}
	}
	check(st, "a", "")
	original := st.Clone()
	applyCloneEvents(t, st, cloneDispatch("a"), receipt("a", v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN))
	check(st, "b", "a")
	applyCloneEvents(t, st, interrupted("b"))
	check(st, "z", "a")
	applyCloneEvents(t, st, &v1.Event{Payload: &v1.Event_EffectCancelRequested{
		EffectCancelRequested: &v1.EffectCancelRequested{EffectId: "z"},
	}})
	check(st, "", "a")
	restored, err := FromSnapshot(st.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	applyCloneEvents(t, restored, receipt("a", v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED))
	check(restored, "", "z")
	failure := failed("z", 1)
	failure.GetProposalAccepted().ConsumedSeq = restored.Seq
	failure.GetProposalAccepted().StateRev = 2
	applyCloneEvents(t, restored, failure)
	check(restored, "", "")
	check(st, "", "a")
	check(original, "a", "")
	applyCloneEvents(t, st, closed())
	check(st, "", "")
}

func TestSnapshotOrderDoesNotChangeWorkIndex(t *testing.T) {
	st := cloneFixture(t, 1024)
	snap := st.Snapshot()
	slices.Reverse(snap.EffectStates)
	slices.Reverse(snap.Executions)
	slices.Reverse(snap.DispatchedEffects)
	restored, err := FromSnapshot(snap)
	if err != nil || !Equal(restored, st) {
		t.Fatalf("restore of unordered snapshot: %v", err)
	}
	p, f := restored.DoneWork()
	if p == nil || p.ExecID != "id-0" || f != nil {
		t.Fatal("unexpected work after restore")
	}
}

func TestDoneWorkWaitsForSiblingBeforeHandlingFailure(t *testing.T) {
	e := completed("live", 1)
	e.GetProposalAccepted().EffectIds = []string{"one", "two"}
	e.GetProposalAccepted().ConsumedSeq = 3
	st, err := Reduce(build(created(), requested("live"), attempt("live", 1), e, cloneDispatch("one"), cloneDispatch("two")))
	if err != nil {
		t.Fatal(err)
	}
	record := func(effect string, outcome v1.OutcomeKnowledge) {
		applyCloneEvents(t, st, &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{
			EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{EffectId: effect, FactId: effect, OutcomeKnowledge: outcome},
		}})
	}
	record("one", v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED)
	if p, f := st.DoneWork(); p != st.Executions.Get("live") || f != nil {
		t.Fatal("failure should wait for remaining effect")
	}
	record("two", v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED)
	if p, f := st.DoneWork(); p != nil || f != st.Executions.Get("live") {
		t.Fatal("settling the last effect did not expose failure")
	}
}
