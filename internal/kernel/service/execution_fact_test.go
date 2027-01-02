package service

import (
	"errors"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestExecutionFactsProjection(t *testing.T) {
	p := &v1.ProposalAccepted{ExecId: "exec", ProposalId: "id", ExecEpoch: 1, StateRev: 2, ConsumedSeq: 3,
		ExactSnapshot: []byte("private"), ExactSnapshotArtifactRef: "ref", BizStateVersion: "v",
		EffectIds: []string{"e"}, ProposalSha256: "hash", ControlKind: 1, WaitEffectIds: []string{"w"}, ResumeAt: &timestamppb.Timestamp{Seconds: 1}, FailureCode: "code", HasOutput: true}
	h := factHistory{events: []*v1.Event{
		{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: p}},
		{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}},
		{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec", InputId: "in", Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{}}}}}}},
	}}
	for _, msg := range []proto.Message{p, h.events[0]} {
		msg.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 1})
	}
	original := make([]*v1.Event, len(h.events))
	want := make([]*v1.Event, len(h.events))
	for i, e := range h.events {
		e.Id, e.SessionId, e.Seq, e.Time = "id", "s", uint64(i+1), &timestamppb.Timestamp{Seconds: 2}
		e.Envelope = &v1.EventEnvelope{Mandatory: []*v1.MandatoryConstraint{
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
	read := func() []*v1.Event {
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
	h := factHistory{events: make([]*v1.Event, 513)}
	for i := range h.events {
		h.events[i] = &v1.Event{SessionId: "s", Seq: uint64(i + 1)}
	}
	for _, last := range []*v1.Event{{SessionId: "s", Seq: 514}, {SessionId: "other", Seq: 513}, {SessionId: "s", Seq: 512}} {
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
	history := factHistory{events: []*v1.Event{{
		SessionId: "s", Seq: 1, Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "old"}},
	}}}
	p := &v1.Proposal{Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE}, Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS}
	conflict, err := checkCommitBarrier(st, &session.Execution{StateRev: 2}, p, func(after uint64, limit int) ([]*v1.Event, error) {
		return history.Read(t.Context(), st.SessionID, after, limit)
	})
	if !errors.Is(err, ErrConflict) || conflict.GetFactsThrough() != st.Seq || conflict.GetStateRev() != 2 || len(conflict.GetNewFacts()) != 0 ||
		len(conflict.GetSupersededFacts()) != 1 || !proto.Equal(conflict.SupersededFacts[0], &v1.SupersededFactRange{FromSeq: 1, ThroughSeq: 1}) {
		t.Fatalf("屏障与可见范围不一致: %v, %v", conflict, err)
	}
	if history.events[0].GetExecutionInterrupted().GetExecId() != "old" {
		t.Fatal("冲突投影修改了历史事件")
	}
}

func TestActiveFactLabelsIncludeNonHistoryFacts(t *testing.T) {
	st := &session.State{CreatedEnvelope: &v1.EventEnvelope{DataLabels: []string{"sensitivity:customer"}}}
	e := &v1.Event{Envelope: &v1.EventEnvelope{Provenance: v1.Provenance_PROVENANCE_OTHER_PARTY}}
	got, err := core.ActiveFactLabels(st, []*v1.Event{e, e})
	if err != nil || !slices.Equal(got, []string{"sensitivity:customer", policy.UntrustedExternal}) {
		t.Fatalf("增量事实的限制未生效: %v, %v", got, err)
	}
	e.Envelope.DataLabels = []string{"unknown"}
	if _, err := core.ActiveFactLabels(st, []*v1.Event{e}); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("未知标签未拒绝: %v", err)
	}
}

func TestActiveLabelsMatchFullTaintMerge(t *testing.T) {
	st := &session.State{Created: &v1.SessionCreated{BusinessLine: "shop"}}
	var ref policy.TaintAccumulator
	ref.Add(st.SessionTaintContext())
	var facts []*v1.Event
	for _, p := range v1.Provenance_value {
		e := &v1.EventEnvelope{BusinessLine: "shop", Provenance: v1.Provenance(p), DataLabels: []string{"sensitivity:internal", "sensitivity:internal", "origin:bl:shop"}}
		ref.Add(session.TaintFromEnvelope(e))
		facts = append(facts, &v1.Event{Envelope: e})
	}
	want, err := policy.NormalizeLabels(ref.Take().Labels)
	if err != nil {
		t.Fatal(err)
	}
	got, err := core.ActiveFactLabels(st, facts)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("labels %v, want %v: %v", got, want, err)
	}
}
