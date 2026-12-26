package call

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestExecSeedIncludesOnlyPendingApprovals(t *testing.T) {
	st := &session.State{
		Executions: session.NewExecutionIndex(session.Execution{ExecID: "exec_1", Active: true, EffectIDs: []string{"eff_ok", "eff_wait"}}),
		EffectStates: session.NewEffectIndex(map[string]session.EffectTrack{
			"eff_ok": {
				Approval: &v2.ApprovalRequested{EffectId: "eff_ok", Summary: "已决"},
				Decision: &v2.ApprovalDecided{EffectId: "eff_ok", Approved: true},
			},
			"eff_wait": {
				Approval: &v2.ApprovalRequested{EffectId: "eff_wait", Summary: "待确认"},
			},
		}),
	}
	seed := execSeed(st)
	if seed.ID != "exec_1" {
		t.Fatalf("Exec ID = %q", seed.ID)
	}
	if len(seed.Effects) != 1 || seed.Effects[0].ID != "eff_wait" || !seed.Effects[0].AwaitingApproval || seed.Effects[0].ApprovalSummary != "待确认" {
		t.Fatalf("unexpected pending effects: %+v", seed.Effects)
	}
}

type progressCapture struct {
	callapi.Observer
	events []*v2.Event
}

func (o *progressCapture) OnEvent(e *v2.Event) { o.events = append(o.events, e) }

func TestCallObserverReceivesOnlyProgressFields(t *testing.T) {
	o := &progressCapture{}
	c := &Call{observer: o}
	envelope := &v2.EventEnvelope{BusinessLine: "private"}
	delivered := &v2.Event{Envelope: envelope, Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
		ExecId: "exec_1", ProposalId: "prop_1", EffectId: "eff_1",
		SpeechText: "进展", ParamsJson: []byte(`{"private":"secret"}`),
	}}}
	approval := &v2.Event{Envelope: envelope, Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{
		ExecId: "exec_1", ExecEpoch: 2, EffectId: "eff_2", Summary: "需确认", Deadline: timestamppb.Now(),
	}}}
	dispatched := &v2.Event{Envelope: envelope, Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
		EffectId: "eff_2", CapabilityVersion: "v1", AdapterId: "private-adapter", Recipient: "private-recipient",
	}}}
	for _, e := range []*v2.Event{delivered, approval, dispatched} {
		if err := c.observe(e); err != nil {
			t.Fatal(err)
		}
	}
	want := []*v2.Event{
		{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
			ExecId: "exec_1", ProposalId: "prop_1", EffectId: "eff_1", SpeechText: "进展",
		}}},
		{Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{
			ExecId: "exec_1", EffectId: "eff_2", Summary: "需确认",
		}}},
		{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{
			EffectId: "eff_2", CapabilityVersion: "v1",
		}}},
	}
	if len(o.events) != len(want) {
		t.Fatalf("收到 %d 个事件，预期 %d 个", len(o.events), len(want))
	}
	for i, e := range o.events {
		if !proto.Equal(e, want[i]) {
			t.Errorf("%T 的进展视图超出所需字段: got=%v want=%v", e.GetPayload(), e, want[i])
		}
	}
}
