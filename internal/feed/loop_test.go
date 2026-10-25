package feed_test

import (
	"testing"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/feed"
)

func TestPublicHidesLoopStateWithoutChangingLog(t *testing.T) {
	e := &v1.Event{SessionId: "s", Seq: 7, Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: "r", Loop: "xinli", LoopState: []byte("secret")}}}
	got := feed.Public(e)
	if len(got.GetAssistantMessage().GetLoopState()) != 0 || string(e.GetAssistantMessage().GetLoopState()) != "secret" || got.GetSeq() != 7 || got.GetAssistantMessage().GetLoop() != "xinli" {
		t.Fatal("loop state leaked or stored event was mutated")
	}
}
