package session_test

import (
	"fmt"
	"testing"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func buildFuzzEvents(data []byte) []*v2.Event {
	const maxEvents = 32
	if len(data) == 0 {
		return nil
	}
	sid := "ses_v1_000_000_fz"
	var out []*v2.Event
	seq := uint64(0)
	for i := 0; i < len(data) && len(out) < maxEvents; i++ {
		b := data[i]
		// 若字节高位触发，构造乱序序号或空事件检验防御路径。
		evSeq := seq + 1
		if b&0x80 != 0 {
			evSeq = uint64(b%5) + 1
		}
		id := fmt.Sprintf("ev-%d", i)
		execID := fmt.Sprintf("ex-%d", (b>>4)&0x3)
		effID := fmt.Sprintf("ef-%d", (b>>2)&0x3)
		ev := &v2.Event{
			Id:        id,
			SessionId: sid,
			Seq:       evSeq,
			Time:      timestamppb.Now(),
		}
		switch b & 0x0f {
		case 0:
			ev.Payload = &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
				BusinessLine: "bl", EndUser: "u1", Target: &v2.TargetRef{TargetId: "t1", Version: "v1"},
			}}
		case 1:
			ev.Payload = &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{
				ExecId: execID, InputId: id, Steered: b&0x40 != 0,
			}}
		case 2:
			ev.Payload = &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{
				ExecId: execID, BizVersion: "v1", ExecEpoch: 1,
			}}
		case 3:
			ev.Payload = &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: execID, ExecEpoch: 1, ProposalId: id, StateRev: 1, ConsumedSeq: seq,
				ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
				EffectIds:   []string{effID},
			}}
		case 4:
			ev.Payload = &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: execID, ExecEpoch: 1, ProposalId: id, StateRev: 1, ConsumedSeq: seq,
				ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			}}
		case 5:
			ev.Payload = &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
				EffectId: effID,
			}}
		case 6:
			ev.Payload = &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
				ExecId: execID, ProposalId: id, EffectId: effID, ParamsJson: []byte(`{}`),
			}}
		case 7:
			ev.Payload = &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{
				ExecId: execID, Reason: "policy",
			}}
		case 8:
			ev.Payload = &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{}}
		case 9:
			ev.Payload = &v2.Event_CallStarted{CallStarted: &v2.CallStarted{CallId: "c1"}}
		case 10:
			ev.Payload = &v2.Event_CallTranscript{CallTranscript: &v2.CallTranscript{CallId: "c1", Role: "user", Text: "hi"}}
		case 11:
			ev.Payload = &v2.Event_CallEnded{CallEnded: &v2.CallEnded{CallId: "c1"}}
		case 12:
			ev.Payload = &v2.Event_ScheduleCreated{ScheduleCreated: &v2.ScheduleCreated{ScheduleId: "s1"}}
		case 13:
			ev.Payload = &v2.Event_ScheduleCancelled{ScheduleCancelled: &v2.ScheduleCancelled{ScheduleId: "s1"}}
		case 14:
			ev.Payload = &v2.Event_ExecutionSuspended{ExecutionSuspended: &v2.ExecutionSuspended{ExecId: execID, ExecEpoch: 1}}
		case 15:
			ev = nil
		}
		if ev != nil && evSeq == seq+1 {
			seq++
		}
		out = append(out, ev)
	}
	return out
}

func FuzzStateApply(f *testing.F) {
	f.Add([]byte{0x00, 0x01, 0x02, 0x03, 0x05, 0x06, 0x04, 0x08})
	f.Add([]byte{0x00, 0x09, 0x0a, 0x0b, 0x08})
	f.Add([]byte{0x01, 0x80, 0x0f, 0x00, 0x00})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		evs := buildFuzzEvents(data)
		s1 := &session.State{}
		var accepted []*v2.Event
		for _, ev := range evs {
			if ev == nil {
				continue
			}
			if err := s1.Apply(ev); err == nil {
				accepted = append(accepted, ev)
			}
		}

		// 确定性重放不变量：被接受的事件序列在空状态上重放必须全部成功且序号一致。
		s2 := &session.State{}
		for i, ev := range accepted {
			if err := s2.Apply(ev); err != nil {
				t.Fatalf("replay diverged at accepted index %d (seq=%d, payload=%T): %v", i, ev.GetSeq(), ev.GetPayload(), err)
			}
		}
		if s1.Seq != s2.Seq {
			t.Fatalf("replay seq mismatch: got %d, want %d", s2.Seq, s1.Seq)
		}
		if (s1.Closed != nil) != (s2.Closed != nil) {
			t.Fatalf("replay closed state mismatch: %v != %v", s1.Closed != nil, s2.Closed != nil)
		}
	})
}
