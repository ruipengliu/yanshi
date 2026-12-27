package service

import (
	"errors"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestExecutionFactsProjection(t *testing.T) {
	p := &v2.ProposalAccepted{ExecId: "exec", ProposalId: "id", ExecEpoch: 1, StateRev: 2, ConsumedSeq: 3,
		ExactSnapshot: []byte("private"), ExactSnapshotArtifactRef: "ref", BizStateVersion: "v",
		EffectIds: []string{"e"}, ProposalSha256: "hash", ControlKind: 1, WaitEffectIds: []string{"w"}, ResumeAt: &timestamppb.Timestamp{Seconds: 1}, FailureCode: "code"}
	h := factHistory{events: []*v2.Event{
		{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: p}},
		{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}},
		{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec", InputId: "in", Input: []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{}}}}}}},
		{Payload: &v2.Event_SummaryCheckpointRecorded{SummaryCheckpointRecorded: &v2.SummaryCheckpointRecorded{
			Summary: &v2.SummaryCheckpointMeta{SummaryId: "id", SummaryRef: "private", SourceDependencies: []*v2.SourceVersion{{}}},
		}}},
	}}
	for _, msg := range []proto.Message{p, h.events[0]} {
		msg.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1})
	}
	original := make([]*v2.Event, len(h.events))
	want := make([]*v2.Event, len(h.events))
	for i, e := range h.events {
		e.Id, e.SessionId, e.Seq, e.Time = "id", "s", uint64(i+1), &timestamppb.Timestamp{Seconds: 2}
		e.Envelope = &v2.EventEnvelope{Mandatory: []*v2.MandatoryConstraint{
			{Kind: session.EffectDisclosuresConstraint}, {Kind: "keep", Value: []byte("ok")}, {Kind: session.InheritedDisclosureConstraint},
		}}
		original[i] = proto.CloneOf(e)
		want[i] = proto.CloneOf(e)
		want[i].Envelope.Mandatory = want[i].Envelope.Mandatory[1:2]
	}
	// 快速投影手写了字段清单。协议扩展时要求新字段先进入等价样本，再决定保留或剔除。
	for _, msg := range []proto.Message{h.events[0], p} {
		view := msg.ProtoReflect()
		fields := view.Descriptor().Fields()
		for i := 0; i < fields.Len(); i++ {
			field := fields.Get(i)
			if field.ContainingOneof() == nil && !view.Has(field) {
				t.Fatalf("投影样本未覆盖 %s", field.FullName())
			}
		}
	}
	a := want[0].GetProposalAccepted()
	a.ExactSnapshot, a.ExactSnapshotArtifactRef, a.BizStateVersion = nil, "", ""
	summary := want[3].GetSummaryCheckpointRecorded().Summary
	summary.SummaryRef, summary.SourceDependencies = "", nil
	read := func() []*v2.Event {
		facts, err := executionFacts(t.Context(), h, "s", 0, uint64(len(want)))
		if err != nil || len(facts) != len(want) {
			t.Fatal(len(facts), err)
		}
		for i, e := range facts {
			if !proto.Equal(e, want[i]) {
				t.Fatalf("第 %d 条事实投影不一致", i)
			}
		}
		return facts
	}
	facts := read()
	for _, e := range facts {
		e.Time.Seconds++
		e.Envelope.Mandatory[0].Value[0]++
	}
	x := facts[0].GetProposalAccepted()
	x.EffectIds[0], x.WaitEffectIds[0], x.ResumeAt.Seconds = "x", "x", 9
	y := facts[2].GetInputAccepted()
	y.Input[0].Kind = nil
	for i, e := range h.events {
		if !proto.Equal(e, original[i]) {
			t.Fatalf("第 %d 条日志被修改", i)
		}
	}
	read()
}

func TestExecutionFactsRejectGap(t *testing.T) {
	h := factHistory{events: make([]*v2.Event, 513)}
	for i := range h.events {
		h.events[i] = &v2.Event{SessionId: "s", Seq: uint64(i + 1)}
	}
	for _, last := range []*v2.Event{{SessionId: "s", Seq: 514}, {SessionId: "other", Seq: 513}, {SessionId: "s", Seq: 512}} {
		h.events[512] = last
		if got, err := executionFacts(t.Context(), h, "s", 0, 514); err == nil || errors.Is(err, session.ErrGone) || got != nil {
			t.Fatalf("错误序列未拒绝: %v", err)
		}
	}
	h.events = h.events[:512]
	if got, err := executionFacts(t.Context(), h, "s", 0, 513); !errors.Is(err, session.ErrGone) || got != nil {
		t.Fatal(err)
	}
}

// 即使导致冲突的控制事实对决策不可见，屏障仍须要求消费到真实上界。
func TestCommitBarrierUsesFullLogBeforeFiltering(t *testing.T) {
	st := &session.State{SessionID: "s", Seq: 1, SupersededExecs: map[string]bool{"old": true}}
	history := factHistory{events: []*v2.Event{{
		SessionId: "s", Seq: 1, Payload: &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: "old"}},
	}}}
	p := &v2.Proposal{Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE}, Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS}
	conflict, err := checkCommitBarrier(t.Context(), history, st, &session.Execution{StateRev: 2}, p)
	if !errors.Is(err, ErrConflict) || conflict.GetFactsThrough() != st.Seq || conflict.GetStateRev() != 2 || len(conflict.GetNewFacts()) != 0 ||
		len(conflict.GetSupersededFacts()) != 1 || !proto.Equal(conflict.SupersededFacts[0], &v2.SupersededFactRange{FromSeq: 1, ThroughSeq: 1}) {
		t.Fatalf("屏障与可见范围不一致: %v, %v", conflict, err)
	}
	if history.events[0].GetExecutionInterrupted().GetExecId() != "old" {
		t.Fatal("冲突投影修改了历史事件")
	}
}

func TestActiveFactLabelsIncludeNonHistoryFacts(t *testing.T) {
	st := &session.State{CreatedEnvelope: &v2.EventEnvelope{DataLabels: []string{"sensitivity:customer"}}}
	e := &v2.Event{Envelope: &v2.EventEnvelope{Provenance: v2.Provenance_PROVENANCE_OTHER_PARTY}}
	got, err := activeFactLabels(st, []*v2.Event{e, e})
	if err != nil || !slices.Equal(got, []string{policy.NoThirdPartyA2A, "sensitivity:customer", policy.UntrustedExternal}) {
		t.Fatalf("增量事实的限制未生效: %v, %v", got, err)
	}
	e.Envelope.DataLabels = []string{"unknown"}
	if _, err := activeFactLabels(st, []*v2.Event{e}); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("未知标签未拒绝: %v", err)
	}
}

func TestActiveLabelsMatchFullTaintMerge(t *testing.T) {
	st := &session.State{Created: &v2.SessionCreated{BusinessLine: "shop"}}
	var ref policy.TaintAccumulator
	ref.Add(st.SessionTaintContext())
	var facts []*v2.Event
	for _, p := range v2.Provenance_value {
		e := &v2.EventEnvelope{BusinessLine: "shop", Provenance: v2.Provenance(p), DataLabels: []string{"sensitivity:internal", "sensitivity:internal", "consent:support"}}
		ref.Add(session.TaintFromEnvelope(e))
		facts = append(facts, &v2.Event{Envelope: e})
	}
	want, err := policy.NormalizeLabels(ref.Take().Labels)
	if err != nil {
		t.Fatal(err)
	}
	got, err := activeFactLabels(st, facts)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("labels %v, want %v: %v", got, want, err)
	}
}
