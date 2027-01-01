package core

import (
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func Equal(a, b *State) bool {
	sa, sb := a.Snapshot(), b.Snapshot()
	return sa != nil && sb != nil && proto.Equal(sa, sb)
}

func created() *v1.Event {
	return &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "a", Version: "1"},
	}}}
}
func requested(exec string) *v1.Event {
	return &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: exec}}}
}
func steered(exec string) *v1.Event {
	return &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: exec, Steered: true}}}
}
func attempt(exec string, epoch uint64) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: exec, BizVersion: "1", ExecEpoch: epoch}}}
}
func completed(exec string, epoch uint64) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
		ExecId: exec, ExecEpoch: epoch, ProposalId: "p_done", StateRev: 1, ConsumedSeq: 1,
		ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
	}}}
}
func failed(exec string, epoch uint64) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
		ExecId: exec, ExecEpoch: epoch, ProposalId: "p_fail", StateRev: 1, ConsumedSeq: 1,
		ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, FailureCode: "failed",
	}}}
}
func interrupted(exec string) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: exec}}}
}
func suspended(exec string, epoch uint64) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ExecutionSuspended{ExecutionSuspended: &v1.ExecutionSuspended{
		ExecId: exec, ExecEpoch: epoch, Reason: "wait", Until: timestamppb.New(time.Unix(2000, 0)),
	}}}
}
func closed() *v1.Event {
	return &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}
}
func build(events ...*v1.Event) []*v1.Event {
	for i, e := range events {
		e.SessionId, e.Seq = "ses_v1_000_000_s", uint64(i+1)
	}
	return events
}
