package service

import (
	"context"
	"fmt"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 直接借出不可变日志页，单独测量读取循环与投影，不计存储后端的解码成本。
type factHistory struct {
	eventlog.Log
	events []*v2.Event
}

func (h factHistory) Read(_ context.Context, _ string, after uint64, limit int) ([]*v2.Event, error) {
	return h.events[after:min(int(after)+limit, len(h.events))], nil
}

func BenchmarkExecutionFacts(b *testing.B) {
	for _, name := range []string{"Small", "Snapshot64KiB"} {
		b.Run(name, func(b *testing.B) {
			h := factHistory{events: make([]*v2.Event, 1024)}
			for i := range h.events {
				e := &v2.Event{SessionId: "s", Seq: uint64(i + 1)}
				switch name {
				case "Small":
					e.Payload = &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: "exec"}}
				case "Snapshot64KiB":
					e.Payload = &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{ExecId: "exec", StateRev: e.Seq, ExactSnapshot: make([]byte, 64<<10)}}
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
			st := &session.State{SessionID: "s", Seq: uint64(n), Created: &v2.SessionCreated{BusinessLine: "biz"},
				Executions: session.NewExecutionIndex(session.Execution{ExecID: "exec", Active: true, Status: session.ExecutionRunning})}
			for i := range n {
				st.ContextFacts = append(st.ContextFacts, &v2.Event{SessionId: "s", Seq: uint64(i + 1), Envelope: &v2.EventEnvelope{
					BusinessLine: "biz", Provenance: v2.Provenance_PROVENANCE_USER_DIRECT, DataLabels: []string{"sensitivity:internal"}},
					Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec", InputId: fmt.Sprintf("input-%06d", i)}}})
			}
			s := Service{Store: &session.Store{Log: factHistory{events: st.ContextFacts}}}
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
