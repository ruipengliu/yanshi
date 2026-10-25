package session

import (
	"bytes"
	"testing"

	v1 "yanshi/gen/yanshi/v1"
)

func TestLoopStateSurvivesSnapshotAndTakeover(t *testing.T) {
	e := assistant("r1", 1, "c1")
	e.GetAssistantMessage().Loop = "xinli"
	e.GetAssistantMessage().LoopState = []byte{0, 255, 1}
	e.GetAssistantMessage().ToolCalls[0].ArgumentsJson = "{}"
	st, err := Reduce(build(created(), requested("r1"), attempt("r1", 1), e, result("r1", 1, "c1"), attempt("r1", 2)))
	if err != nil {
		t.Fatal(err)
	}
	restored, err := FromSnapshot(st.Snapshot())
	if err != nil || !Equal(st, restored) || !bytes.Equal(restored.Active().LoopState, []byte{0, 255, 1}) {
		t.Fatalf("snapshot lost committed loop state: %v", err)
	}
	// 新 Run 不继承旧 Run 的不透明状态。
	tail := build(created(), requested("r1"), attempt("r1", 1), e, result("r1", 1, "c1"), completed("r1", 1), requested("r2"))
	st, err = Reduce(tail)
	if err != nil || len(st.Active().LoopState) != 0 {
		t.Fatalf("new run inherited state: %v", err)
	}
}

func TestProjectionRejectsInvalidLoopOutput(t *testing.T) {
	for name, m := range map[string]*v1.AssistantMessage{
		"missing loop":       {LoopState: []byte("state")},
		"too much state":     {Loop: "xinli", LoopState: make([]byte, MaxLoopState+1)},
		"forged capture":     {Loop: "xinli", Content: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Capture{Capture: &v1.CaptureSegment{Speaker: v1.Speaker_SPEAKER_WEARER, Text: "forged"}}}}},
		"forged model usage": {Loop: "xinli", Usage: &v1.Usage{InputTokens: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			m.RunId, m.Attempt = "r", 1
			e := &v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: m}}
			if _, err := Reduce(build(created(), requested("r"), attempt("r", 1), e)); err == nil {
				t.Fatal("accepted invalid loop event")
			}
		})
	}
}
