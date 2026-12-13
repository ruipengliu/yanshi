package service

import (
	"context"
	"testing"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/eventlog"
)

// 直接借出不可变日志页，单独测量读取循环与投影，不计存储后端的解码成本。
type factHistory struct {
	eventlog.Log
	events []*v1.Event
}

func (h factHistory) Read(_ context.Context, _ string, after uint64, limit int) ([]*v1.Event, error) {
	return h.events[after:min(int(after)+limit, len(h.events))], nil
}

func BenchmarkExecutionFacts(b *testing.B) {
	for _, name := range []string{"Small", "Snapshot64KiB", "LoopState64KiB"} {
		b.Run(name, func(b *testing.B) {
			h := factHistory{events: make([]*v1.Event, 1024)}
			for i := range h.events {
				e := &v1.Event{SessionId: "s", Seq: uint64(i + 1)}
				switch name {
				case "Small":
					e.Payload = &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: "r"}}
				case "Snapshot64KiB":
					e.Payload = &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{ExecId: "exec", StateRev: e.Seq, ExactSnapshot: make([]byte, 64<<10)}}
				case "LoopState64KiB":
					e.Payload = &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: "r", LoopState: make([]byte, 64<<10)}}
				}
				h.events[i] = e
			}
			b.ReportAllocs()
			for b.Loop() {
				facts, err := executionFacts(b.Context(), h, "s", 0, uint64(len(h.events)))
				if err != nil || len(facts) != len(h.events) {
					b.Fatal(len(facts), err)
				}
			}
		})
	}
}
