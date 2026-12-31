package feed

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestPublicStripsPrivateFields(t *testing.T) {
	for _, tc := range []struct {
		name  string
		event *v1.Event
		want  *v1.Event
	}{
		{
			name: "envelope only",
			event: &v1.Event{Id: "e1", SessionId: "s", Seq: 1, Envelope: &v1.EventEnvelope{ExecId: "private"}, Payload: &v1.Event_SessionClosed{
				SessionClosed: &v1.SessionClosed{By: "u"},
			}},
			want: &v1.Event{Id: "e1", SessionId: "s", Seq: 1, Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "u"}}},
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
	allowed := map[protoreflect.Name]bool{
		"session_created": true, "target_switched": true, "input_accepted": true,
		"execution_started": true, "execution_suspended": true, "execution_interrupted": true,
		"approval_requested": true, "approval_decided": true, "session_closed": true,
		"schedule_created": true, "schedule_cancelled": true, "schedule_fired": true,
		"artifact_copied": true, "output_delivered": true, "output_blocked": true,
	}
	fields := (&v1.Event{}).ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		if allowed[f.Name()] {
			continue
		}
		e := eventWithPayloadNumber(t, f.Number())
		if got := Public(e); got != nil {
			t.Errorf("field %s (%d) was exposed: %T", f.Name(), f.Number(), got.GetPayload())
		}
	}
	for _, e := range []*v1.Event{
		nil,
		{Payload: nil},
		{Payload: (*v1.Event_ExecutionStarted)(nil)},
		{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ProposalId: "p", ExactSnapshot: []byte("private snapshot"),
		}}},
	} {
		if got := Public(e); got != nil {
			t.Errorf("event with payload %T was exposed", e.GetPayload())
		}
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
	e.Payload = &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "u"}}
	got := Public(e)
	if got == nil || got.GetSessionClosed().GetBy() != "u" || len(got.ProtoReflect().GetUnknown()) != 0 ||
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
	visible := &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "u"}}}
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
			ExecId: "run_1", ProposalId: "prop_1", EffectId: "eff_1", ParamsJson: []byte(`{"text":"hello"}`),
		}},
	}
	delivered.GetOutputDelivered().ProtoReflect().SetUnknown(unknown)
	delivered.ProtoReflect().SetUnknown(unknown)

	pubDelivered := Public(delivered)
	wantDelivered := &v1.Event{
		Id: "e1", SessionId: "ses", Seq: 5,
		Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{
			ExecId: "run_1", ProposalId: "prop_1", EffectId: "eff_1", ParamsJson: []byte(`{"text":"hello"}`),
		}},
	}
	if !proto.Equal(pubDelivered, wantDelivered) || len(pubDelivered.GetOutputDelivered().ProtoReflect().GetUnknown()) != 0 {
		t.Fatalf("unexpected public OutputDelivered: got=%v want=%v", pubDelivered, wantDelivered)
	}

	blocked := &v1.Event{
		Id: "e2", SessionId: "ses", Seq: 6, Envelope: env,
		Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
			ExecId: "run_1", ExecEpoch: 1, ProposalId: "prop_1", EffectId: "eff_1",
			Reason: "moderation_blocked", Labels: []string{"unsafe"},
		}},
	}
	blocked.GetOutputBlocked().ProtoReflect().SetUnknown(unknown)
	pubBlocked := Public(blocked)
	wantBlocked := &v1.Event{
		Id: "e2", SessionId: "ses", Seq: 6,
		Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
			ExecId: "run_1", ExecEpoch: 1, ProposalId: "prop_1", EffectId: "eff_1",
			Reason: "moderation_blocked", Labels: []string{"unsafe"},
		}},
	}
	if !proto.Equal(pubBlocked, wantBlocked) || len(pubBlocked.GetOutputBlocked().ProtoReflect().GetUnknown()) != 0 {
		t.Fatalf("unexpected public OutputBlocked: got=%v want=%v", pubBlocked, wantBlocked)
	}
}

func TestPublicTerminalProposal(t *testing.T) {
	for _, kind := range []v1.ExecutionControlKind{
		v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
		v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
		v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
		v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
	} {
		m := &v1.ProposalAccepted{ExecId: "run", ControlKind: kind, EffectIds: []string{"secret"}, FailureCode: "private", ExactSnapshot: []byte("secret")}
		m.ProtoReflect().SetUnknown(protowire.AppendString(protowire.AppendTag(nil, 101, protowire.BytesType), "secret"))
		event := &v1.Event{Seq: 7, SessionId: "session", Envelope: &v1.EventEnvelope{Subject: "private"}, Payload: &v1.Event_ProposalAccepted{ProposalAccepted: m}}
		for _, aud := range []Audience{AudienceEndUser, AudienceEndUserInteractionsV1} {
			got, ok := Project(event, aud)
			if kind != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE && kind != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL {
				if ok || got != nil {
					t.Errorf("nonterminal proposal exposed for %s", aud)
				}
				continue
			}
			want := &v1.Event{Seq: 7, SessionId: "session", Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{ExecId: "run", ControlKind: kind}}}
			if !ok || !proto.Equal(got, want) || len(m.GetExactSnapshot()) == 0 {
				t.Errorf("unexpected terminal projection for %s", aud)
			}
		}
	}
}
