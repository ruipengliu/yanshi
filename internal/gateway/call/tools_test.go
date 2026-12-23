package call

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/platform/realtime"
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
	ev := realtime.Event{Kind: realtime.ToolCall, ResponseID: "reply", CallID: "tool", Name: "fixture_tool", Arguments: `{}`}
	c.toolCall(ev)
	c.toolCall(ev)
	if (mediaOutput{c}).TrySay("等候", []realtime.Turn{{Role: "user", Text: "进展"}}) {
		t.Fatal("工具审核前接受了插播")
	}
	if c.toolsPending != 1 || len(c.writes) != 2 || rt.added != 0 || rt.spoken != 0 {
		t.Fatalf("待处理回调 %d，待写 %d，额外上下文 %d，已插播 %d", c.toolsPending, len(c.writes), rt.added, rt.spoken)
	}
}
