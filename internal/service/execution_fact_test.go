package service

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/session"
)

func TestExecutionFactsProjection(t *testing.T) {
	p := &v1.ProposalAccepted{ExecId: "exec", ProposalId: "id", ExecEpoch: 1, StateRev: 2, ConsumedSeq: 3,
		ExactSnapshot: []byte("private"), ExactSnapshotArtifactRef: "ref", BizStateVersion: "v",
		EffectIds: []string{"e"}, ProposalSha256: "hash", ControlKind: 1, WaitEffectIds: []string{"w"}, ResumeAt: &timestamppb.Timestamp{Seconds: 1}, FailureCode: "code"}
	m := &v1.AssistantMessage{RunId: "r", Attempt: 2, Content: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{}}}},
		ToolCalls: []*v1.ToolCall{{CallId: "call"}}, Model: "model", Usage: &v1.Usage{InputTokens: 2}, Reasoning: "reason",
		DurationMs: 4, FirstTokenMs: 3, FinishReason: "done", SourceConsumedSeq: 1, LoopState: []byte("private"), LoopStateVersion: "v"}
	h := factHistory{events: []*v1.Event{
		{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: p}},
		{Payload: &v1.Event_AssistantMessage{AssistantMessage: m}},
		{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "r", LiveEndpoint: "private"}}},
		{Payload: &v1.Event_SummaryCheckpointRecorded{SummaryCheckpointRecorded: &v1.SummaryCheckpointRecorded{
			Summary: &v1.SummaryCheckpointMeta{SummaryId: "id", SummaryRef: "private", SourceDependencies: []*v1.SourceVersion{{}}},
		}}},
		{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: "r", LoopStateVersion: "private"}}},
	}}
	for _, msg := range []proto.Message{p, m, h.events[0]} {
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
	for _, msg := range []proto.Message{h.events[0], p, m} {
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
	b := want[1].GetAssistantMessage()
	b.LoopState, b.LoopStateVersion = nil, ""
	want[2].GetAttemptStarted().LiveEndpoint = ""
	summary := want[3].GetSummaryCheckpointRecorded().Summary
	summary.SummaryRef, summary.SourceDependencies = "", nil
	want[4].GetAssistantMessage().LoopStateVersion = ""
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
	y := facts[1].GetAssistantMessage()
	y.Content[0].Kind, y.ToolCalls[0].CallId, y.Usage.InputTokens = nil, "x", 9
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
