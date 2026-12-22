package feed

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestPublicAllowsLegacyPayloads(t *testing.T) {
	for n := protoreflect.FieldNumber(10); n <= 38; n++ {
		if n == 33 {
			continue // 已保留的 CaptureAppended 编号。
		}
		e := eventWithPayloadNumber(t, n)
		if got, ok := Project(e, AudienceEndUser); !ok || got != e {
			t.Errorf("field %d must pass through without a copy, got %T, ok = %v", n, got.GetPayload(), ok)
		}
	}
}

// 外部循环的状态只用于下一步请求，不发给客户端（ADR-0062 第 2 条）；原事件不被修改。
func TestPublicStripsLoopState(t *testing.T) {
	e := &v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{
		RunId: "r", LoopState: []byte("s"), LoopStateVersion: "v"}}}
	got := Public(e).GetAssistantMessage()
	if got.GetLoopState() != nil || got.GetLoopStateVersion() != "" || got.GetRunId() != "r" {
		t.Fatalf("public %v", got)
	}
	if string(e.GetAssistantMessage().GetLoopState()) != "s" {
		t.Fatal("original event modified")
	}
	plain := &v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: "r"}}}
	if Public(plain) != plain {
		t.Fatal("event without loop state copied")
	}
}

func TestPublicStripsPrivateFields(t *testing.T) {
	for _, tc := range []struct {
		name  string
		event *v1.Event
		want  *v1.Event
	}{
		{
			name: "envelope only",
			event: &v1.Event{Id: "e1", SessionId: "s", Seq: 1, Envelope: &v1.EventEnvelope{ExecId: "private"}, Payload: &v1.Event_RunCompleted{
				RunCompleted: &v1.RunCompleted{RunId: "r"},
			}},
			want: &v1.Event{Id: "e1", SessionId: "s", Seq: 1, Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: "r"}}},
		},
		{
			name: "live endpoint",
			event: &v1.Event{Payload: &v1.Event_AttemptStarted{
				AttemptStarted: &v1.AttemptStarted{RunId: "r", Attempt: 2, LiveEndpoint: "http://internal"},
			}},
			want: &v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "r", Attempt: 2}}},
		},
		{
			name: "loop state version only",
			event: &v1.Event{Payload: &v1.Event_AssistantMessage{
				AssistantMessage: &v1.AssistantMessage{RunId: "r", LoopStateVersion: "private"},
			}},
			want: &v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: "r"}}},
		},
		{
			name: "stream evidence references",
			event: &v1.Event{Seq: 2, Envelope: &v1.EventEnvelope{ArtifactRefs: []string{"private"}},
				Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: &v1.StreamEvidenceRecorded{
					StreamId: "stream", EvidenceVersion: 1, SentThrough: proto.Uint64(0), ConfirmedContentRef: "private",
					ConfirmedSegments: []*v1.ConfirmedStreamSegment{{EndSample: 12, ContentRef: "private"}},
				}}},
			want: &v1.Event{Seq: 2, Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: &v1.StreamEvidenceRecorded{
				StreamId: "stream", EvidenceVersion: 1, SentThrough: proto.Uint64(0), ConfirmedSegments: []*v1.ConfirmedStreamSegment{{EndSample: 12}},
			}}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := proto.Clone(tc.event)
			got := Public(tc.event)
			if got == tc.event || !proto.Equal(got, tc.want) || !proto.Equal(tc.event, original) {
				t.Fatalf("public event = %v, original = %v", got, tc.event)
			}
		})
	}
}

func TestPublicRejectsUnlistedPayloads(t *testing.T) {
	fields := (&v1.Event{}).ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		n := f.Number()
		if n <= 38 || f.Name() == "stream_evidence_recorded" || f.Name() == "output_delivered" || f.Name() == "output_blocked" {
			continue
		}
		e := eventWithPayloadNumber(t, n)
		if got := Public(e); got != nil {
			t.Errorf("field %d was exposed: %T", n, got.GetPayload())
		}
	}
	for _, e := range []*v1.Event{
		nil,
		{Payload: nil},
		{Payload: (*v1.Event_AttemptStarted)(nil)},
		{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ProposalId: "p", ExactSnapshot: []byte("private snapshot"),
		}}},
	} {
		if got := Public(e); got != nil {
			t.Errorf("event with payload %T was exposed", e.GetPayload())
		}
	}
}

func TestPublicStreamEvidenceStripsUnknownNestedFields(t *testing.T) {
	segment := &v1.ConfirmedStreamSegment{EndSample: 10}
	unknown := protowire.AppendString(protowire.AppendTag(nil, 100, protowire.BytesType), "private")
	segment.ProtoReflect().SetUnknown(unknown)
	m := &v1.StreamEvidenceRecorded{ConfirmedSegments: []*v1.ConfirmedStreamSegment{segment}}
	m.ProtoReflect().SetUnknown(unknown)
	e := &v1.Event{Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: m}}
	got := Public(e).GetStreamEvidenceRecorded()
	if len(got.ProtoReflect().GetUnknown()) != 0 || len(got.GetConfirmedSegments()[0].ProtoReflect().GetUnknown()) != 0 {
		t.Fatal("unknown nested fields were exposed")
	}
}

func TestPublicUnknownWirePayload(t *testing.T) {
	raw := protowire.AppendTag(nil, 50000, protowire.BytesType)
	raw = protowire.AppendString(raw, "private future payload")
	e := &v1.Event{}
	if err := proto.Unmarshal(raw, e); err != nil {
		t.Fatal(err)
	}
	if got := Public(e); got != nil {
		t.Fatal("unknown payload was exposed")
	}

	// 二进制订阅可能转发保存在公开事件旁的未知字段。
	e.Payload = &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: "r"}}
	got := Public(e)
	if got == nil || got.GetRunCompleted().GetRunId() != "r" || len(got.ProtoReflect().GetUnknown()) != 0 ||
		len(e.ProtoReflect().GetUnknown()) != len(raw) {
		t.Fatalf("public event = %v, original = %v", got, e)
	}
}

func TestProjectAudience(t *testing.T) {
	private := &v1.Event{
		Envelope: &v1.EventEnvelope{ExecId: "x"},
		Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "x", ProposalId: "p", ExactSnapshot: []byte("private snapshot"),
		}},
	}
	for _, e := range []*v1.Event{private, {}} {
		if got, ok := Project(e, AudienceInternal); !ok || got != e {
			t.Fatalf("internal event = %v, ok = %v", got, ok)
		}
	}
	visible := &v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: "r"}}}
	for _, aud := range []Audience{"", "unknown"} {
		if got, ok := Project(visible, aud); ok || got != nil {
			t.Fatalf("audience %q received %v, ok = %v", aud, got, ok)
		}
	}
	if got, ok := Project(nil, AudienceInternal); ok || got != nil {
		t.Fatalf("internal nil event = %v, ok = %v", got, ok)
	}
}

func eventWithPayloadNumber(t *testing.T, n protoreflect.FieldNumber) *v1.Event {
	t.Helper()
	e := &v1.Event{}
	msg := e.ProtoReflect()
	field := msg.Descriptor().Fields().ByNumber(n)
	if field == nil || field.ContainingOneof() == nil || field.ContainingOneof().Name() != "payload" {
		t.Fatalf("field %d is not an Event payload", n)
	}
	msg.Mutable(field)
	return e
}

func TestInteractionAudienceV1(t *testing.T) {
	at := &timestamppb.Timestamp{Seconds: 11}
	unknown := protowire.AppendTag(nil, 99, protowire.VarintType)
	unknown = protowire.AppendVarint(unknown, 123)
	at.ProtoReflect().SetUnknown(unknown)
	for _, tc := range []struct {
		source, want *v1.Event
	}{
		{
			source: &v1.Event{Payload: &v1.Event_InteractionOpened{InteractionOpened: &v1.InteractionOpened{
				InteractionId: "interaction", ExecId: "exec", Kind: "custom", Version: 1,
				ResponderScope: []string{"device"}, Deadline: at, PayloadRef: "artifact://controlled",
			}}},
			want: &v1.Event{Payload: &v1.Event_InteractionOpened{InteractionOpened: &v1.InteractionOpened{
				InteractionId: "interaction", Version: 1, Deadline: &timestamppb.Timestamp{Seconds: 11},
			}}},
		},
		{
			source: &v1.Event{Payload: &v1.Event_InteractionResponded{InteractionResponded: &v1.InteractionResponded{
				InteractionId: "interaction", Version: 1, Responder: "device", ResponseId: "receipt",
				ResponseSha256: "digest", ResponseRef: "artifact://answer",
			}}},
			want: &v1.Event{Payload: &v1.Event_InteractionResponded{InteractionResponded: &v1.InteractionResponded{
				InteractionId: "interaction", Version: 1,
			}}},
		},
	} {
		tc.source.Id, tc.source.SessionId, tc.source.Seq, tc.source.Time = "e", "session", 17, at
		tc.want.Id, tc.want.SessionId, tc.want.Seq = "e", "session", 17
		tc.want.Time = &timestamppb.Timestamp{Seconds: 11}
		tc.source.Envelope = &v1.EventEnvelope{ArtifactRefs: []string{"artifact://internal"}}
		tc.source.ProtoReflect().SetUnknown(unknown)
		before := proto.CloneOf(tc.source)

		if got := Public(tc.source); got != nil {
			t.Fatalf("旧受众收到事件 %v", got)
		}
		if got, ok := Project(tc.source, AudienceEndUserInteractionsV1); !ok || !proto.Equal(got, tc.want) {
			t.Fatalf("端侧投影 = %v，期望 %v", got, tc.want)
		}
		if got, ok := Project(tc.source, AudienceInternal); !ok || got != tc.source || !proto.Equal(got, before) {
			t.Fatalf("内部事件受投影影响: %v", got)
		}
	}

	for _, e := range []*v1.Event{
		{Payload: (*v1.Event_InteractionOpened)(nil)},
		{Payload: &v1.Event_InteractionResponded{}},
		{Payload: &v1.Event_InteractionOpened{InteractionOpened: &v1.InteractionOpened{InteractionId: "i"}}},
	} {
		if got, ok := Project(e, AudienceEndUserInteractionsV1); got != nil || ok {
			t.Fatalf("无有效交互版本的事件被放行: %v", got)
		}
	}
}

func TestPublicProjectsOutputEvents(t *testing.T) {
	unknown := protowire.AppendString(protowire.AppendTag(nil, 100, protowire.BytesType), "private")
	env := &v1.EventEnvelope{ExecId: "exec-private", Subject: "internal-sub"}

	delivered := &v1.Event{
		Id: "e1", SessionId: "ses", Seq: 5, Envelope: env,
		Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{
			RunId: "run_1", ProposalId: "prop_1", EffectId: "eff_1", ParamsJson: []byte(`{"text":"hello"}`),
		}},
	}
	delivered.GetOutputDelivered().ProtoReflect().SetUnknown(unknown)
	delivered.ProtoReflect().SetUnknown(unknown)

	pubDelivered := Public(delivered)
	wantDelivered := &v1.Event{
		Id: "e1", SessionId: "ses", Seq: 5,
		Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{
			RunId: "run_1", ProposalId: "prop_1", EffectId: "eff_1", ParamsJson: []byte(`{"text":"hello"}`),
		}},
	}
	if !proto.Equal(pubDelivered, wantDelivered) || len(pubDelivered.GetOutputDelivered().ProtoReflect().GetUnknown()) != 0 {
		t.Fatalf("unexpected public OutputDelivered: got=%v want=%v", pubDelivered, wantDelivered)
	}

	blocked := &v1.Event{
		Id: "e2", SessionId: "ses", Seq: 6, Envelope: env,
		Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
			RunId: "run_1", Attempt: 1, ProposalId: "prop_1", EffectId: "eff_1",
			Reason: "moderation_blocked", Labels: []string{"unsafe"},
		}},
	}
	blocked.GetOutputBlocked().ProtoReflect().SetUnknown(unknown)
	pubBlocked := Public(blocked)
	wantBlocked := &v1.Event{
		Id: "e2", SessionId: "ses", Seq: 6,
		Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
			RunId: "run_1", Attempt: 1, ProposalId: "prop_1", EffectId: "eff_1",
			Reason: "moderation_blocked", Labels: []string{"unsafe"},
		}},
	}
	if !proto.Equal(pubBlocked, wantBlocked) || len(pubBlocked.GetOutputBlocked().ProtoReflect().GetUnknown()) != 0 {
		t.Fatalf("unexpected public OutputBlocked: got=%v want=%v", pubBlocked, wantBlocked)
	}
}
