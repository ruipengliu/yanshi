package session

import (
	"testing"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/workqueue"
)

func triggered(id string, seq uint64) *v1.Event {
	e := requested(id)
	m := e.GetRunRequested()
	m.Trigger = &v1.Trigger{Stream: StreamTranscript, CaptureSeq: seq}
	m.Input = []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "整理交谈"}}}}
	m.InputId = TriggerInputID(StreamTranscript, seq)
	return e
}

func TestTriggerProjectionAndProvenance(t *testing.T) {
	st, err := Reduce(build(created(), captured("cap", wearer("原话")), triggered("r1", 2)))
	if err != nil {
		t.Fatal(err)
	}
	if st.Captures.Streams[StreamTranscript].TriggeredSeq != 2 || st.Active().Trigger == nil || st.WorkClass().Priority != workqueue.Background {
		t.Fatalf("trigger projection: %+v", st)
	}
	if pieces := st.Pieces(); len(pieces) != 0 {
		t.Fatalf("platform trigger became user evidence: %+v", pieces)
	}
	restored, err := FromSnapshot(st.Snapshot())
	if err != nil || !Equal(st, restored) || restored.Active().Trigger == nil || restored.Captures.Streams[StreamTranscript].TriggeredSeq != 2 {
		t.Fatalf("snapshot lost trigger: %v", err)
	}
	cp := st.Clone()
	next := captured("next", wearer("新原话"))
	next.SessionId, next.Seq = st.SessionID, st.Seq+1
	if err := cp.Apply(next); err != nil {
		t.Fatal(err)
	}
	if st.Captures.Streams[StreamTranscript].LastSeq != 2 || cp.Captures.Streams[StreamTranscript].LastSeq != next.Seq {
		t.Fatal("clone shares mutable stream positions")
	}
}

func TestTriggerInvalid(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*v1.RunRequested)
	}{
		{"missing stream", func(m *v1.RunRequested) { m.Trigger.Stream = "" }},
		{"missing platform marker", func(m *v1.RunRequested) { m.Trigger = nil }},
		{"wrong position", func(m *v1.RunRequested) { m.Trigger.CaptureSeq = 1 }},
		{"future position", func(m *v1.RunRequested) { m.Trigger.CaptureSeq = 3 }},
		{"wrong input id", func(m *v1.RunRequested) { m.InputId = "client" }},
		{"non text", func(m *v1.RunRequested) { m.Input = nil }},
		{"from call", func(m *v1.RunRequested) { m.FromCall = "call" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := triggered("r", 2)
			tc.edit(e.GetRunRequested())
			if _, err := Reduce(build(created(), captured("cap", wearer("x")), e)); err == nil {
				t.Fatal("accepted invalid trigger")
			}
		})
	}
	if _, err := Reduce(build(created(), captured("cap", wearer("x")), triggered("r1", 2), &v1.Event{Payload: &v1.Event_RunInterrupted{RunInterrupted: &v1.RunInterrupted{RunId: "r1"}}}, triggered("r2", 2))); err == nil {
		t.Fatal("triggered a consumed position after failed/interrupted run")
	}
}
