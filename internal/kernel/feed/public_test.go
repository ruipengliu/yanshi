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
			source: &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: "interaction", AdapterId: "interaction", CapabilityVersion: "1",
				Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
				Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{
					ExecId: "exec", Kind: "custom", Version: 1,
					ResponderScope: []string{"device"}, Deadline: at, PayloadRef: "artifact://controlled",
				}},
			}}},
			want: &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: "interaction", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
				Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{
					Version: 1, Deadline: &timestamppb.Timestamp{Seconds: 11},
				}},
			}}},
		},
		{
			source: &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: "interaction", FactId: "receipt", ReceiverReceiptId: "receipt",
				Kind: v1.EffectKind_EFFECT_KIND_INTERACTION, InteractionVersion: 1,
				ReportedBy: "device", EvidenceSha256: "digest", EvidenceRef: "artifact://answer",
				OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			}}},
			want: &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: "interaction", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION, InteractionVersion: 1,
				OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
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
		{Payload: (*v1.Event_EffectDispatched)(nil)},
		{Payload: &v1.Event_EffectEvidenceRecorded{}},
		{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: "i", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY}}},
		{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "i", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
			Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{}},
		}}},
		{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "i", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, InteractionVersion: 1,
		}}},
		{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "i", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
		}}},
	} {
		if got, ok := Project(e, AudienceEndUserInteractionsV1); got != nil || ok {
			t.Fatalf("无有效交互版本的事件被放行: %v", got)
		}
	}
}

func TestAuditStripsEffectDisclosureAndReportedBy(t *testing.T) {
	dispatched := &v1.Event{
		Id: "e1", SessionId: "ses-secret", Seq: 1,
		Envelope: &v1.EventEnvelope{EndUser: "alice@example.com"},
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "eff-1", AdapterId: "interaction", CapabilityVersion: "1",
			Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
			Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{
				ExecId: "exec-1", Kind: "secret-form", Version: 1,
				ResponderScope: []string{"alice@example.com"}, PayloadRef: "artifact://secret-payload",
			}},
		}},
	}
	audDispatch := Audit(dispatched)
	if audDispatch.GetEffectDispatched().GetDisclosure() != nil || audDispatch.GetEffectDispatched().GetKind() != v1.EffectKind_EFFECT_KIND_INTERACTION {
		t.Fatalf("audit leaked disclosure or lost kind: %v", audDispatch)
	}

	evidence := &v1.Event{
		Id: "e2", SessionId: "ses-secret", Seq: 2,
		Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "eff-1", FactId: "resp-1", ReceiverReceiptId: "resp-1",
			OutcomeKnowledge:   v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			EvidenceRef:        "artifact://secret-answer",
			ReportedBy:         "alice@example.com",
			Kind:               v1.EffectKind_EFFECT_KIND_INTERACTION,
			InteractionVersion: 2,
		}},
	}
	audEvidence := Audit(evidence)
	rec := audEvidence.GetEffectEvidenceRecorded()
	if rec.GetReportedBy() != "" || rec.GetEvidenceRef() != "" || rec.GetInteractionVersion() != 0 ||
		rec.GetKind() != v1.EffectKind_EFFECT_KIND_INTERACTION {
		t.Fatalf("audit leaked sensitive interaction evidence fields: %v", audEvidence)
	}

	outDispatched := &v1.Event{
		Id: "e3", SessionId: "ses-secret", Seq: 3,
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "eff-out", AdapterId: "output", CapabilityVersion: "1",
			Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
				ExecId: "exec-1", ProposalId: "prop-1", ParamsJson: []byte(`{"text":"secret reply"}`),
				SafetyProjection: &v1.SafetyProjection{Texts: []string{"secret reply"}},
			}},
		}},
	}
	audOut := Audit(outDispatched)
	if audOut.GetEffectDispatched().GetDisclosure() != nil || audOut.GetEffectDispatched().GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT {
		t.Fatalf("audit leaked output disclosure or lost kind: %v", audOut)
	}

	outCancel := Audit(&v1.Event{Id: "e4", SessionId: "ses-secret", Seq: 4, Payload: &v1.Event_EffectCancelRequested{
		EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: "eff-out", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "exec-1", ProposalId: "prop-1",
			Reason: "secret-custom-reason", Labels: []string{"lbl-1"},
		},
	}})
	if cr := outCancel.GetEffectCancelRequested(); cr.GetReason() != "custom_redacted" || cr.GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT || len(cr.GetLabels()) != 1 {
		t.Fatalf("audit failed to redact output cancel reason: %v", outCancel)
	}

	schedDispatched := Audit(&v1.Event{
		Id: "e5", SessionId: "ses-secret", Seq: 5,
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "sched:s1", AdapterId: "schedule", CapabilityVersion: "1",
			Kind: v1.EffectKind_EFFECT_KIND_SCHEDULE,
			Disclosure: &v1.EffectDispatched_Schedule{Schedule: &v1.ScheduleDisclosure{
				ScheduleId: "s1", By: "end_user",
				Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "secret reminder"}}}},
			}},
		}},
	})
	if schedDispatched.GetEffectDispatched().GetDisclosure() != nil || schedDispatched.GetEffectDispatched().GetKind() != v1.EffectKind_EFFECT_KIND_SCHEDULE {
		t.Fatalf("audit leaked schedule disclosure or lost kind: %v", schedDispatched)
	}
	schedCancel := Audit(&v1.Event{Id: "e6", SessionId: "ses-secret", Seq: 6, Payload: &v1.Event_EffectCancelRequested{
		EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: "sched:s1", Kind: v1.EffectKind_EFFECT_KIND_SCHEDULE, By: "end_user", Reason: "cancelled",
		},
	}})
	if cr := schedCancel.GetEffectCancelRequested(); cr.GetBy() != "" || cr.GetReason() != "cancelled" || cr.GetKind() != v1.EffectKind_EFFECT_KIND_SCHEDULE {
		t.Fatalf("audit schedule cancel mismatch: %v", schedCancel)
	}
	capCancel := Audit(&v1.Event{Id: "e5", SessionId: "ses-secret", Seq: 5, Payload: &v1.Event_EffectCancelRequested{
		EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: "eff-cap", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, By: "alice@example.com", Reason: "user secret note",
		},
	}})
	if cr := capCancel.GetEffectCancelRequested(); cr.GetBy() != "" || cr.GetReason() != "custom_redacted" || cr.GetKind() != v1.EffectKind_EFFECT_KIND_CAPABILITY {
		t.Fatalf("audit leaked non-output cancel fields: %v", capCancel)
	}
}

func TestPublicProjectsOutputEvents(t *testing.T) {
	unknown := protowire.AppendString(protowire.AppendTag(nil, 100, protowire.BytesType), "private")
	env := &v1.EventEnvelope{ExecId: "exec-private", Subject: "internal-sub"}

	delivered := &v1.Event{
		Id: "e1", SessionId: "ses", Seq: 5, Envelope: env,
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "eff_1", AdapterId: "output", CapabilityVersion: "v1",
			Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
				ExecId: "run_1", ProposalId: "prop_1", ParamsJson: []byte(`{"text":"hello"}`),
				SafetyProjection: &v1.SafetyProjection{Texts: []string{"internal"}},
			}},
		}},
	}
	delivered.GetEffectDispatched().GetOutput().ProtoReflect().SetUnknown(unknown)
	delivered.GetEffectDispatched().ProtoReflect().SetUnknown(unknown)
	delivered.ProtoReflect().SetUnknown(unknown)

	pubDelivered := Public(delivered)
	wantDelivered := &v1.Event{
		Id: "e1", SessionId: "ses", Seq: 5,
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "eff_1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
				ExecId: "run_1", ProposalId: "prop_1", ParamsJson: []byte(`{"text":"hello"}`),
			}},
		}},
	}
	if !proto.Equal(pubDelivered, wantDelivered) ||
		len(pubDelivered.GetEffectDispatched().ProtoReflect().GetUnknown()) != 0 ||
		len(pubDelivered.GetEffectDispatched().GetOutput().ProtoReflect().GetUnknown()) != 0 {
		t.Fatalf("unexpected public output dispatch: got=%v want=%v", pubDelivered, wantDelivered)
	}
	for _, reject := range []*v1.Event{
		{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: "eff_1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT}}},
		{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "eff_1", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "run_1"}},
		}}},
	} {
		if got := Public(reject); got != nil {
			t.Fatalf("non-output EffectDispatched was exposed: %v", got)
		}
	}

	blocked := &v1.Event{
		Id: "e2", SessionId: "ses", Seq: 6, Envelope: env,
		Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: "eff_1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			ExecId: "run_1", ExecEpoch: 1, ProposalId: "prop_1",
			Reason: "moderation_blocked", Labels: []string{"unsafe"},
		}},
	}
	blocked.GetEffectCancelRequested().ProtoReflect().SetUnknown(unknown)
	pubBlocked := Public(blocked)
	wantBlocked := &v1.Event{
		Id: "e2", SessionId: "ses", Seq: 6,
		Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: "eff_1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			ExecId: "run_1", ExecEpoch: 1, ProposalId: "prop_1",
			Reason: "moderation_blocked", Labels: []string{"unsafe"},
		}},
	}
	if !proto.Equal(pubBlocked, wantBlocked) || len(pubBlocked.GetEffectCancelRequested().ProtoReflect().GetUnknown()) != 0 {
		t.Fatalf("unexpected public output cancel: got=%v want=%v", pubBlocked, wantBlocked)
	}
	if got := Public(&v1.Event{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
		EffectId: "eff_2", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, Reason: "internal",
	}}}); got != nil {
		t.Fatalf("non-output EffectCancelRequested was exposed: %v", got)
	}
}

func TestPublicTerminalProposal(t *testing.T) {
	for _, tc := range []struct {
		name            string
		kind            v1.ExecutionControlKind
		hasOutput       bool
		failureCode     string
		wantExposed     bool
		wantFailureCode string
	}{
		{name: "done_no_output", kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE, failureCode: "private", wantExposed: true},
		{name: "done_with_output", kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE, hasOutput: true, failureCode: "budget_exceeded", wantExposed: true},
		{name: "fail_private_code", kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, failureCode: "private", wantExposed: true, wantFailureCode: "custom_redacted"},
		{name: "fail_known_code", kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, hasOutput: true, failureCode: "budget_exceeded", wantExposed: true, wantFailureCode: "budget_exceeded"},
		{name: "fail_empty_code", kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, wantExposed: true},
		{name: "continue", kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE, failureCode: "private"},
		{name: "wait_effects", kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, failureCode: "private"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &v1.ProposalAccepted{
				ExecId: "run", ControlKind: tc.kind, HasOutput: tc.hasOutput,
				EffectIds: []string{"secret"}, FailureCode: tc.failureCode, ExactSnapshot: []byte("secret"),
			}
			m.ProtoReflect().SetUnknown(protowire.AppendString(protowire.AppendTag(nil, 101, protowire.BytesType), "secret"))
			event := &v1.Event{Seq: 7, SessionId: "session", Envelope: &v1.EventEnvelope{Subject: "private"}, Payload: &v1.Event_ProposalAccepted{ProposalAccepted: m}}
			for _, aud := range []Audience{AudienceEndUser, AudienceEndUserInteractionsV1} {
				got, ok := Project(event, aud)
				if !tc.wantExposed {
					if ok || got != nil {
						t.Errorf("nonterminal proposal exposed for %s", aud)
					}
					continue
				}
				want := &v1.Event{Seq: 7, SessionId: "session", Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
					ExecId: "run", ControlKind: tc.kind, HasOutput: tc.hasOutput, FailureCode: tc.wantFailureCode,
				}}}
				if !ok || !proto.Equal(got, want) || len(m.GetExactSnapshot()) == 0 {
					t.Errorf("unexpected terminal projection for %s: got=%v want=%v", aud, got, want)
				}
			}
		})
	}
}
