package core

import (
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestRedoSupersedesAndSurvivesSnapshot(t *testing.T) {
	req := requested("r1")
	req.GetInputAccepted().Input = textBlocks("hi")
	st, err := Reduce(build(
		created(),
		req,
		attempt("r1", 1),
		completed("r1", 1),
	))
	if err != nil {
		t.Fatal(err)
	}
	redo := &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r2", RedoOf: "r1", InputId: "redo1", Input: textBlocks("hi")}}}
	redo.SessionId, redo.Seq = st.SessionID, st.Seq+1
	if err := st.Apply(redo); err != nil {
		t.Fatalf("apply redo: %v", err)
	}
	if !st.SupersededExecs["r1"] {
		t.Fatalf("expected r1 to be superseded: %+v", st.SupersededExecs)
	}
	restored, err := FromSnapshot(st.Snapshot())
	if err != nil || !Equal(st, restored) || !restored.SupersededExecs["r1"] {
		t.Fatalf("snapshot lost superseded exec: %v", err)
	}
	if !restored.EventSuperseded(&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		EffectId: "e1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
		Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "r1"}},
	}}}) {
		t.Fatal("EventSuperseded did not match superseded execution")
	}
	if restored.EventSuperseded(&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		EffectId: "e2", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
		Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "r2"}},
	}}}) {
		t.Fatal("EventSuperseded matched active execution")
	}
	if err := restored.Apply(&v1.Event{SessionId: restored.SessionID, Seq: restored.Seq + 1, Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "r2"}}}); err != nil {
		t.Fatalf("interrupt redo: %v", err)
	}
	if !restored.SupersededExecs["r1"] {
		t.Fatal("interrupting redo restored original execution")
	}
}
