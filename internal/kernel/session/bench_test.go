package session

import (
	"fmt"
	"google.golang.org/protobuf/proto"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func benchState(b *testing.B, execs int) *State {
	var evs []*v2.Event
	evs = append(evs, created())
	for i := range execs {
		id := fmt.Sprintf("r%d", i)
		done := completed(id, 1)
		done.GetProposalAccepted().ConsumedSeq = uint64(len(evs) + 2)
		evs = append(evs, requested(id), attempt(id, 1), done)
	}
	evs = append(evs, requested("live"), attempt("live", 1))
	st, err := Reduce(build(evs...))
	if err != nil {
		b.Fatal(err)
	}
	return st
}

// BenchmarkCheck：每次提交的校验代价不应随已结束执行数量显著增长。
func BenchmarkCheck(b *testing.B) {
	for _, n := range []int{10, 100, 1000, 10000} {
		st := benchState(b, n)
		payload := &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId: "live", ExecEpoch: 1, ProposalId: "p", StateRev: 1, ConsumedSeq: st.Seq - 1,
			ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
		}}
		b.Run(fmt.Sprint(n, "execs"), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if err := st.Check(&v2.Event{SessionId: "ses_v1_000_000_s", Payload: payload}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// 历史输入分别绑定可撤回来源，长会话不应在每条事件上重新复制此前所有来源。
func BenchmarkSessionTaintContext(b *testing.B) {
	for _, n := range []int{1, 32, 256, 1024} {
		st := &State{Created: &v2.SessionCreated{BusinessLine: "shop"}}
		for i := range n {
			id := fmt.Sprintf("input-%06d", n-i)
			st.History = append(st.History,
				&v2.Event{Envelope: &v2.EventEnvelope{BusinessLine: "shop", Provenance: v2.Provenance_PROVENANCE_USER_DIRECT},
					Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: id, InputId: id, Input: textBlocks("用户输入")}}},
				&v2.Event{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{ExecId: id}}},
			)
		}
		b.Run(fmt.Sprint(n, "inputs"), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if len(st.SessionTaintContext().Sources) != n {
					b.Fatal("输入来源丢失")
				}
			}
		})
	}
}

// 复用仓库的 benchState，仅测快照从字节恢复为可用投影的代价。
func BenchmarkRestoreSnapshot(b *testing.B) {
	for _, n := range []int{10, 1000, 10000} {
		b.Run(fmt.Sprintf("%dexecs", n), func(b *testing.B) {
			st := benchState(b, n)
			raw, err := proto.Marshal(st.Snapshot())
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				var snap v2.SessionSnapshot
				if err := proto.Unmarshal(raw, &snap); err != nil {
					b.Fatal(err)
				}
				next, err := FromSnapshot(&snap)
				if err != nil || next.Seq != st.Seq {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(raw)), "snapshot-B")
		})
	}
}
