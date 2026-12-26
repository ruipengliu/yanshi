package session_test

import (
	"fmt"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"google.golang.org/protobuf/proto"
)

func terminalState(t testing.TB, n int) *session.State {
	t.Helper()
	s := &session.State{SessionID: "s", Seq: 1, Created: &v2.SessionCreated{BusinessLine: "biz", EndUser: "user"}}
	for i := 0; i <= n; i++ {
		events := sampleContractEvents()
		id := fmt.Sprintf("exec-%04d", i)
		events[0].GetExecutionStarted().ExecId = id
		if err := applyNext(s, events[0]); err != nil {
			t.Fatal(err)
		}
		if i == n {
			break
		}
		p := events[1].GetProposalAccepted()
		p.ExecId = id
		p.ControlKind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
		p.ExactSnapshot = make([]byte, 8192)
		if err := applyNext(s, events[1]); err != nil {
			t.Fatal(err)
		}
	}
	return s
}
func TestTerminalPayload(t *testing.T) {
	s := terminalState(t, 100)
	if len(s.Executions.Get("exec-0000").ExactSnapshot) > 0 {
		t.Fatal("retained settled payload")
	}
	events := sampleContractEvents()
	p := events[1].GetProposalAccepted()
	p.ExecId = "exec-0100"
	p.EffectIds = []string{"effect"}
	p.ControlKind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
	for _, e := range events[1:3] {
		if err := applyNext(s, e); err != nil {
			t.Fatal(err)
		}
	}
	snap := s.Snapshot()
	restored, err := session.FromSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range []*session.State{s, restored} {
		if len(state.Executions.Get(p.ExecId).ExactSnapshot) == 0 {
			t.Fatal("discarded pending effect state")
		}
		if err := applyNext(state, proto.CloneOf(events[4])); err != nil {
			t.Fatal(err)
		}
		if len(state.Executions.Get(p.ExecId).ExactSnapshot) > 0 {
			t.Fatal("retained settled state")
		}
	}
	if !session.Equal(s, restored) || len(p.ExactSnapshot) != 2 {
		t.Fatal("snapshot replay changed facts")
	}
	snap.Version--
	if _, err := session.FromSnapshot(snap); err == nil {
		t.Fatal("accepted old projection")
	}
}

func BenchmarkTerminalProjection(b *testing.B) {
	for _, n := range []int{1, 100, 1000} {
		s := terminalState(b, n)
		raw, err := proto.Marshal(s.Snapshot())
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("restore/%d", n), func(b *testing.B) {
			b.ReportMetric(float64(len(raw)), "snapshot-B")
			for range b.N {
				var snap v2.SessionSnapshot
				if err := proto.Unmarshal(raw, &snap); err != nil {
					b.Fatal(err)
				}
				if _, err := session.FromSnapshot(&snap); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("commit/%d", n), func(b *testing.B) {
			e := sampleContractEvents()[1]
			p := e.GetProposalAccepted()
			p.ExecId = fmt.Sprintf("exec-%04d", n)
			p.ControlKind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
			p.ExactSnapshot = make([]byte, 8192)
			for range b.N {
				if err := applyNext(s.Clone(), e); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
