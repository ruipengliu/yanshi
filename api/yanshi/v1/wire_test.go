package yanshiv1

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestWireEventRoundTripAndClone(t *testing.T) {
	ev := &Event{
		Id:        "e1",
		SessionId: "s1",
		Seq:       1,
		Envelope:  &EventEnvelope{BusinessLine: "acme", EndUser: "u1"},
		Payload: &Event_InputAccepted{InputAccepted: &InputAccepted{
			ExecId:  "exec1",
			InputId: "in1",
			Input:   []*ContentBlock{{Kind: &ContentBlock_Text{Text: &Text{Text: "hello"}}}},
		}},
	}
	raw, err := MarshalEvent(ev)
	if err != nil {
		t.Fatalf("MarshalEvent: %v", err)
	}
	got, err := UnmarshalEvent(raw)
	if err != nil {
		t.Fatalf("UnmarshalEvent: %v", err)
	}
	if !EqualEvents(ev, got) {
		t.Fatalf("round-trip mismatch")
	}
	cp, err := CloneEvent(ev)
	if err != nil {
		t.Fatalf("CloneEvent: %v", err)
	}
	cp.Id = "mutated"
	cp.GetInputAccepted().GetInput()[0].GetText().Text = "mutated"
	if ev.Id != "e1" || ev.GetInputAccepted().GetInput()[0].GetText().GetText() != "hello" {
		t.Fatalf("CloneEvent aliased original")
	}
	bad := &Event{Id: string([]byte{0xff, 0xfe}), SessionId: "s1", Seq: 1}
	if _, err := CloneEvent(bad); err == nil {
		t.Fatalf("expected CloneEvent to reject invalid UTF-8")
	}
}

func TestWireSnapshotRoundTripPreservesAllFields(t *testing.T) {
	snap := &SessionSnapshot{
		SessionId:         "s1",
		Seq:               7,
		EffectStates:      []*EffectStateSnapshot{{EffectId: "ef1", OutcomeKnowledge: OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED}},
		DispatchedEffects: []string{"ef1"},
		EffectDisclosures: map[string][]byte{"ef1": {1, 2, 3}},
		SupersededExecs:   []string{"exec0"},
		Schedules:         []*ScheduleSnapshot{{Disclosure: &ScheduleDisclosure{ScheduleId: "sch1"}}},
		Inputs:            []*InputSnapshot{{Id: "in1", ExecId: "exec1"}},
	}
	raw, err := MarshalSnapshot(snap)
	if err != nil {
		t.Fatalf("MarshalSnapshot: %v", err)
	}
	got, err := UnmarshalSnapshot(raw)
	if err != nil {
		t.Fatalf("UnmarshalSnapshot: %v", err)
	}
	if !proto.Equal(snap, got) {
		t.Fatalf("snapshot round-trip lost fields")
	}
	cp := CloneSnapshot(snap)
	cp.SupersededExecs[0] = "exec9"
	cp.EffectDisclosures["ef1"][0] = 99
	if snap.SupersededExecs[0] != "exec0" || snap.EffectDisclosures["ef1"][0] != 1 {
		t.Fatalf("CloneSnapshot aliased maps/slices")
	}
}
