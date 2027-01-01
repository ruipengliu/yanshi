package transition

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestBarrierTrackerAndExhaustion(t *testing.T) {
	var b BarrierTracker
	if b.ShouldDebounce("e1", 1, time.Second) {
		t.Fatal("fresh tracker must not debounce")
	}
	var retry bool
	b, retry = b.RecordConflict("e1", 1, 2)
	if !retry || b.Retries != 1 || !b.ShouldDebounce("e1", 1, time.Second) || b.ShouldDebounce("e1", 1, 0) {
		t.Fatalf("unexpected first conflict state: %+v retry=%v", b, retry)
	}
	b, retry = b.RecordConflict("e1", 1, 2)
	if !retry || b.Retries != 2 {
		t.Fatalf("unexpected second conflict state: %+v retry=%v", b, retry)
	}
	b, retry = b.RecordConflict("e1", 1, 2)
	if retry || b.Retries != 3 {
		t.Fatalf("expected exhaustion on third conflict: %+v retry=%v", b, retry)
	}
	// 切换 state_rev 或 exec_id 后重试计数清零。
	b, retry = b.RecordConflict("e1", 2, 2)
	if !retry || b.Retries != 1 {
		t.Fatalf("expected reset on new state_rev: %+v retry=%v", b, retry)
	}

	st := &session.State{SessionID: "s1"}
	mustApply := func(e *v1.Event) {
		t.Helper()
		if err := st.Apply(e); err != nil {
			t.Fatalf("Apply(%d): %v", e.Seq, err)
		}
	}
	mustApply(&v1.Event{SessionId: "s1", Seq: 1, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u1", Target: &v1.TargetRef{TargetId: "t1", Version: "v1"}}}})
	mustApply(&v1.Event{SessionId: "s1", Seq: 2, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1", Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}}}}}})
	exec := st.Executions.Get("e1")
	if _, ok := PlanBarrierExhaustion(BarrierExhaustionInput{State: st, Exec: exec, ExpectedStateRev: 99}); ok {
		t.Fatal("stale state_rev must be rejected")
	}
	trailing := []*v1.Event{
		{Seq: 2, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: "e1", Steered: true,
			Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "steer-1"}}}},
		}}},
		{Seq: 99, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: "e1", Steered: true,
			Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "future"}}}},
		}}},
	}
	events, ok := PlanBarrierExhaustion(BarrierExhaustionInput{
		State: st, Exec: exec, ExpectedStateRev: exec.StateRev, TrailingEvents: trailing, NextExecID: "e2",
	})
	if !ok || len(events) != 3 {
		t.Fatalf("expected 3 events with re-queued steer, got ok=%v len=%d", ok, len(events))
	}
	if events[0].GetProposalAccepted().GetFailureCode() != "barrier_exhausted" ||
		events[1].GetOutputBlocked().GetReason() != "barrier_exhausted" ||
		events[2].GetInputAccepted().GetExecId() != "e2" ||
		len(events[2].GetInputAccepted().GetInput()) != 1 ||
		events[2].GetInputAccepted().GetInput()[0].GetText().GetText() != "steer-1" {
		t.Fatalf("unexpected exhaustion events: %+v", events)
	}
	eventsNoSteer, ok := PlanBarrierExhaustion(BarrierExhaustionInput{
		State: st, Exec: exec, ExpectedStateRev: exec.StateRev, NextExecID: "e2",
	})
	if !ok || len(eventsNoSteer) != 2 {
		t.Fatalf("expected 2 events without steer, got ok=%v len=%d", ok, len(eventsNoSteer))
	}
}

func TestClassifyPostCommitAndApprovalDeadline(t *testing.T) {
	if got := ClassifyPostCommit(nil, "e1", true); got != PostCommitNone {
		t.Fatalf("nil state = %v, want PostCommitNone", got)
	}
	st := &session.State{SessionID: "s1"}
	mustApply := func(e *v1.Event) {
		t.Helper()
		if err := st.Apply(e); err != nil {
			t.Fatalf("Apply(%d): %v", e.Seq, err)
		}
	}
	mustApply(&v1.Event{SessionId: "s1", Seq: 1, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u1", Target: &v1.TargetRef{TargetId: "t1", Version: "v1"}}}})
	mustApply(&v1.Event{SessionId: "s1", Seq: 2, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e1"}}})
	mustApply(&v1.Event{SessionId: "s1", Seq: 3, Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
		ExecId: "e1", ExecEpoch: 1, BizVersion: "v1", StartSeq: 2, WorkerId: "w1",
	}}})
	mustApply(&v1.Event{SessionId: "s1", Seq: 4, Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
		ExecId: "e1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 3, ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
		WaitEffectIds: []string{"eff1"}, EffectIds: []string{"eff1"},
	}}})
	if got := ClassifyPostCommit(st, "e1", true); got != PostCommitDispatchWaiting {
		t.Fatalf("waiting with work = %v, want PostCommitDispatchWaiting", got)
	}
	if got := ClassifyPostCommit(st, "e1", false); got != PostCommitNone {
		t.Fatalf("waiting without work = %v, want PostCommitNone", got)
	}
	early := time.Unix(1700000010, 0).UTC()
	late := time.Unix(1700000100, 0).UTC()
	mustApply(&v1.Event{SessionId: "s1", Seq: 5, Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
		ExecId: "e1", EffectId: "eff1", Deadline: timestamppb.New(early),
	}}})
	if got := EarliestPendingApprovalDeadline(st, st.Executions.Get("e1"), late); !got.Equal(early) {
		t.Fatalf("deadline = %v, want %v", got, early)
	}
	mustApply(&v1.Event{SessionId: "s1", Seq: 6, Payload: &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{
		ExecId: "e1", EffectId: "eff1", Approved: true,
	}}})
	if got := EarliestPendingApprovalDeadline(st, st.Executions.Get("e1"), late); !got.Equal(late) {
		t.Fatalf("decided approval must not clamp deadline: got %v want %v", got, late)
	}
}

func TestIntentDisclosureHelpers(t *testing.T) {
	if got := IntentExit(v1.EffectKind_EFFECT_KIND_OUTPUT, 0); got != policy.ExitReplyArtifact {
		t.Fatalf("output exit = %v", got)
	}
	if got := IntentExit(v1.EffectKind_EFFECT_KIND_OUTPUT, policy.ExitCapabilityAdapter); got != 0 {
		t.Fatalf("mismatched exit must fail closed, got %v", got)
	}
	if got := IntentExit(v1.EffectKind_EFFECT_KIND_CAPABILITY, policy.ExitCapabilityAdapter); got != policy.ExitCapabilityAdapter {
		t.Fatalf("capability exit = %v", got)
	}

	st := &session.State{SessionID: "s1"}
	if err := st.Apply(&v1.Event{SessionId: "s1", Seq: 1, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u1", Target: &v1.TargetRef{TargetId: "t1", Version: "v1"}}}}); err != nil {
		t.Fatalf("Apply(1): %v", err)
	}
	outIntent := &v1.EffectIntent{
		Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, Recipient: "u1", Resource: "output://u1/r1",
		DataLabels: []string{"public"},
	}
	merged := MergeProposalIntentTaint(
		policy.TaintContext{Labels: []string{"session_label"}},
		[]*v1.MandatoryConstraint{{Kind: "prop.k", Version: 1}},
		outIntent,
		[]string{"u1"},
	)
	if !merged.RestrictDestinations || len(merged.Labels) != 2 || len(merged.Mandatory) != 1 {
		t.Fatalf("unexpected merged taint: %+v", merged)
	}
	req := BuildEffectDisclosureRequest(st, outIntent, IntentDisclosureSpec{
		AdapterID:        outputAdapterID,
		Capability:       &v1.AdapterCapabilitySpec{CapabilityId: "output", CapabilityVersion: "v1", AllowedDataLabels: []string{"public"}},
		LocalDestination: true,
	}, merged, policy.ExitReplyArtifact)
	if req.Capability != nil {
		t.Fatalf("local output must strip catalog capability, got %+v", req.Capability)
	}
	extReq := BuildEffectDisclosureRequest(st, &v1.EffectIntent{
		Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, Recipient: "bank", Resource: "acct-1",
	}, IntentDisclosureSpec{
		AdapterID:  "bank-adapter",
		Capability: &v1.AdapterCapabilitySpec{CapabilityId: "transfer", CapabilityVersion: "v1"},
	}, merged, policy.ExitCapabilityAdapter)
	if extReq.Capability.GetCapabilityId() != "transfer" || extReq.AllowedLabels == nil {
		t.Fatalf("external capability request mismatch: %+v", extReq)
	}
}
