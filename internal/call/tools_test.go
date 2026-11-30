package call

import (
	"testing"

	"yanshi/internal/realtime"
)

type speechCounter struct {
	realtime.Session
	added, spoken int
}

func (s *speechCounter) AddContext([]realtime.Turn) error {
	s.added++
	return nil
}

func (s *speechCounter) Say(string) error {
	s.spoken++
	return nil
}

func TestToolCallbackBlocksSpeechBeforeAudit(t *testing.T) {
	rt := &speechCounter{}
	c := &Call{rt: rt, writes: make(chan func(), 2)}
	ev := realtime.Event{Kind: realtime.ToolCall, ResponseID: "reply", CallID: "tool", Name: "run_task", Arguments: `{}`}
	c.toolCall(ev)
	c.toolCall(ev)
	c.enqueueSpeech("等候")
	if c.toolsPending != 1 || len(c.writes) != 2 || len(c.speak) != 1 || rt.added != 0 || rt.spoken != 0 {
		t.Fatalf("待处理回调 %d，待写 %d，待播 %d，额外上下文 %d，已插播 %d", c.toolsPending, len(c.writes), len(c.speak), rt.added, rt.spoken)
	}
}
