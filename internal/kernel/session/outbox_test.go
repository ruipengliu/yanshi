package session

import (
	"context"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestSelectEnvelope(t *testing.T) {
	base := func(tail ...*v1.Event) []*v1.Event {
		return append([]*v1.Event{created(), requested("r1"), attempt("r1", 1)}, tail...)
	}
	proposalAccept := func(stateRev uint64, effectID string) *v1.Event {
		return &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", StateRev: stateRev, ConsumedSeq: 2, EffectIds: []string{effectID},
		}}}
	}
	cases := []struct {
		name                             string
		prefix                           []*v1.Event
		event                            *v1.Event
		kind                             outbox.Kind
		run, call, proposal, effect, rsn string
	}{
		{"completed", base(), completed("r1", 1), outbox.ExecutionCompleted, "r1", "", "", "", ""},
		{"failed", base(), failed("r1", 1), outbox.ExecutionFailed, "r1", "", "", "", ""},
		{"approval", base(proposalAccept(1, "c")), &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{ExecId: "r1", ExecEpoch: 1, EffectId: "c", Deadline: timestamppb.New(time.Unix(1_700_000_000, 0))}}}, outbox.ApprovalRequested, "r1", "c", "", "", ""},
		{"interaction", base(), &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "i1", AdapterId: "interaction", CapabilityVersion: "v1",
			Kind:       v1.EffectKind_EFFECT_KIND_INTERACTION,
			Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{ExecId: "r1", Version: 1}},
		}}}, outbox.InteractionPending, "r1", "i1", "", "", ""},
		{"closed", base(completed("r1", 1)), closed(), outbox.SessionClosed, "", "", "", "", ""},
		{"proposal accepted does not emit output", base(), proposalAccept(1, "e1"), "", "", "", "", "", ""},
		{"output delivered", base(proposalAccept(1, "e1")), &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "e1", AdapterId: "output", CapabilityVersion: "v1",
			Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "r1", ProposalId: "p1", ParamsJson: []byte(`{"text":"hello"}`)}},
		}}}, outbox.OutputDelivered, "r1", "", "p1", "e1", ""},
		{"output blocked moderation", base(proposalAccept(1, "e1")), &v1.Event{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: "e1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", Reason: "moderation_blocked",
		}}}, outbox.OutputBlocked, "r1", "", "p1", "e1", "moderation_blocked"},
		{"output blocked after interrupt", base(proposalAccept(1, "e1"), interrupted("r1")), &v1.Event{Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
			EffectId: "e1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", Reason: "interrupted",
		}}}, outbox.OutputBlocked, "r1", "", "p1", "e1", "interrupted"},
		{"ordinary input", base(completed("r1", 1)), requested("r2"), "", "", "", "", "", ""},
		{"ordinary steering", base(), steered("r1"), "", "", "", "", "", ""},
		{"interrupted", base(), interrupted("r1"), "", "", "", "", "", ""},
		{"suspended", base(), suspended("r1", 1), "", "", "", "", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, err := Reduce(build(tc.prefix...))
			if err != nil {
				t.Fatal(err)
			}
			tc.event.SessionId, tc.event.Seq = "ses_v1_000_000_s", st.Seq+1
			if err := st.Check(tc.event); err != nil {
				t.Fatal(err)
			}
			before := st.Clone()
			got := SelectEnvelopes(st, tc.event)
			if !Equal(before, st) {
				t.Fatal("selector mutated projection")
			}
			if tc.kind == "" {
				if len(got) != 0 {
					t.Fatalf("unexpected envelopes: %+v", got)
				}
				return
			}
			want := []outbox.Envelope{{EnvelopeID: outbox.ID("ses_v1_000_000_s", tc.event.Seq, tc.kind), BusinessLine: "bl", EndUser: "u", SessionID: "ses_v1_000_000_s",
				Seq: tc.event.Seq, Kind: tc.kind, ExecID: tc.run, CallID: tc.call, TargetID: st.Target.GetTargetId(), TargetVersion: st.Target.GetVersion(),
				ProposalID: tc.proposal, EffectID: tc.effect, Reason: tc.rsn}}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("envelopes=%+v want=%+v", got, want)
			}
		})
	}
	t.Run("barrier exhausted emits both failed and output_blocked", func(t *testing.T) {
		st, err := Reduce(build(base()...))
		if err != nil {
			t.Fatal(err)
		}
		ev := &v1.Event{SessionId: "ses_v1_000_000_s", Seq: st.Seq + 1, Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 1, ProposalId: "sys:barrier_exhausted:r1:0", StateRev: 1, ConsumedSeq: 2,
			ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, FailureCode: "barrier_exhausted",
		}}}
		if err := st.Check(ev); err != nil {
			t.Fatal(err)
		}
		got := SelectEnvelopes(st, ev)
		if len(got) != 2 || got[0].Kind != outbox.ExecutionFailed || got[1].Kind != outbox.OutputBlocked || got[1].Reason != "barrier_exhausted" {
			t.Fatalf("barrier exhausted envelopes = %+v", got)
		}
	})
}

// 同批创建、切版本、结束多个 Execution：必须按每个事件之前的投影选择，不能都套最终版本。
func TestCommitEnvelopeUsesPerEventTarget(t *testing.T) {
	for _, wake := range []bool{false, true} {
		cores := memstore.New(memstore.Options{}).CoreStores()
		o := cores.Outbox
		s := &Store{Log: cores.Log, Waking: cores.Waking, Outbox: o, Clock: clock.Real{}, IDs: ids.Sequential("e")}
		st := &State{SessionID: "ses_v1_000_000_s"}
		switchTarget := &v1.Event{Payload: &v1.Event_TargetSwitched{TargetSwitched: &v1.TargetSwitched{
			From: &v1.TargetRef{TargetId: "a", Version: "1"}, To: &v1.TargetRef{TargetId: "a", Version: "2"}}}}
		r2Fail := failed("r2", 1)
		r2Fail.GetProposalAccepted().ConsumedSeq = 5
		events := []*v1.Event{created(), requested("r1"), attempt("r1", 1), completed("r1", 1), switchTarget,
			requested("r2"), attempt("r2", 1), r2Fail, closed()}
		err := s.Update(context.Background(), st, func(*State) (Decision, error) { return Decision{Events: events, Wake: wake}, nil })
		if err != nil {
			t.Fatal(err)
		}
		got, err := o.List(context.Background(), "bl")
		if err != nil || len(got) != 3 {
			t.Fatalf("got=%+v err=%v", got, err)
		}
		if got[0].TargetVersion != "1" || got[1].TargetVersion != "2" || got[2].TargetVersion != "2" {
			t.Fatalf("wrong versions: %+v", got)
		}
		if got[0].Kind != outbox.ExecutionCompleted || got[1].Kind != outbox.ExecutionFailed || got[2].Kind != outbox.SessionClosed {
			t.Fatalf("wrong kinds: %+v", got)
		}
	}
}

func TestInvalidBatchLeavesNoEnvelopes(t *testing.T) {
	cores := memstore.New(memstore.Options{}).CoreStores()
	o := cores.Outbox
	s := &Store{Log: cores.Log, Outbox: o, Clock: clock.Real{}, IDs: ids.Sequential("e")}
	st := &State{SessionID: "ses_v1_000_000_s"}
	err := s.Commit(context.Background(), st, created(), requested("r1"), attempt("r1", 1), completed("r1", 1), failed("r1", 1))
	if err == nil {
		t.Fatal("invalid batch accepted")
	}
	rows, err := o.List(context.Background(), "bl")
	if err != nil || len(rows) != 0 || st.Seq != 0 {
		t.Fatalf("invalid batch leaked: %+v %v", rows, err)
	}
}
