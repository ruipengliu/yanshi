package service

import (
	"context"
	"fmt"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/eventlog"
	"yanshi/internal/session"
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

// 同一批事实既参与会话边界推导又提供决策增量，后者不应按事件重复复制会话的所有来源。
func BenchmarkBuildDecideRequest(b *testing.B) {
	for _, n := range []int{1, 32, 256, 1024} {
		b.Run(fmt.Sprint(n, "inputs"), func(b *testing.B) {
			st := &session.State{SessionID: "s", Seq: uint64(n), Created: &v1.SessionCreated{BusinessLine: "biz"},
				Executions: map[string]*session.Execution{"exec": {ExecID: "exec", Active: true, Status: session.ExecutionRunning}}}
			for i := range n {
				st.History = append(st.History, &v1.Event{SessionId: "s", Seq: uint64(i + 1), Envelope: &v1.EventEnvelope{
					BusinessLine: "biz", Provenance: v1.Provenance_PROVENANCE_USER_DIRECT, DataLabels: []string{"sensitivity:internal"}},
					Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{InputId: fmt.Sprintf("input-%06d", i)}}})
			}
			s := Service{Store: &session.Store{Log: factHistory{events: st.History}}}
			b.ReportAllocs()
			for b.Loop() {
				req, err := s.BuildDecideRequest(b.Context(), st, "exec")
				if err != nil || len(req.GetNewFacts()) != n || len(req.GetActiveDataLabels()) != 1 {
					b.Fatal(err)
				}
			}
		})
	}
}
