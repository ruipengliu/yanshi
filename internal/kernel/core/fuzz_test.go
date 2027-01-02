package core_test

import (
	"fmt"
	"testing"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
)

func buildFuzzEvents(data []byte) []*v1.Event {
	const maxEvents = 32
	if len(data) == 0 {
		return nil
	}
	sid := "ses_v1_000_000_fz"
	var out []*v1.Event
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
		ev := &v1.Event{
			Id:        id,
			SessionId: sid,
			Seq:       evSeq,
			Time:      timestamppb.Now(),
		}
		switch b & 0x0f {
		case 0:
			ev.Payload = &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
				BusinessLine: "bl", EndUser: "u1", Target: &v1.TargetRef{TargetId: "t1", Version: "v1"},
			}}
		case 1:
			ev.Payload = &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: execID, InputId: id, Steered: b&0x40 != 0,
			}}
		case 2:
			ev.Payload = &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
				ExecId: execID, BizVersion: "v1", ExecEpoch: 1,
			}}
		case 3:
			ev.Payload = &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: execID, ExecEpoch: 1, ProposalId: id, StateRev: 1, ConsumedSeq: seq,
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
				EffectIds:   []string{effID},
			}}
		case 4:
			ev.Payload = &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: execID, ExecEpoch: 1, ProposalId: id, StateRev: 1, ConsumedSeq: seq,
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			}}
		case 5:
			ev.Payload = &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: effID,
			}}
		case 6:
			ev.Payload = &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: effID, AdapterId: "output", CapabilityVersion: "1",
				Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
				Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: execID, ProposalId: id, ParamsJson: []byte(`{}`)}},
			}}
		case 7:
			ev.Payload = &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
				EffectId: effID, Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: execID, Reason: "policy",
			}}
		case 8:
			ev.Payload = &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{}}
		case 9:
			ev.Payload = &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: "i1", AdapterId: "interaction", CapabilityVersion: "1",
				Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
				Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{
					ExecId: execID, Version: 1,
				}},
			}}
		case 10:
			ev.Payload = &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: "i1", FactId: "r1", ReceiverReceiptId: "r1",
				Kind: v1.EffectKind_EFFECT_KIND_INTERACTION, InteractionVersion: 1,
				OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			}}
		case 11:
			ev.Payload = &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: effID}}
		case 12:
			ev.Payload = &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: "sched:s1", AdapterId: "schedule", CapabilityVersion: "1",
				Kind: v1.EffectKind_EFFECT_KIND_SCHEDULE, Disclosure: &v1.EffectDispatched_Schedule{Schedule: &v1.ScheduleDisclosure{ScheduleId: "s1"}},
			}}
		case 13:
			ev.Payload = &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
				EffectId: "sched:s1", Kind: v1.EffectKind_EFFECT_KIND_SCHEDULE,
			}}
		case 14:
			ev.Payload = &v1.Event_ExecutionSuspended{ExecutionSuspended: &v1.ExecutionSuspended{ExecId: execID, ExecEpoch: 1}}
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
		s1 := &core.State{}
		var accepted []*v1.Event
		for _, ev := range evs {
			if ev == nil {
				continue
			}
			if err := s1.Apply(ev); err == nil {
				accepted = append(accepted, ev)
			}
		}

		// 确定性重放不变量：被接受的事件序列在空状态上重放必须全部成功且序号一致。
		s2 := &core.State{}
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
