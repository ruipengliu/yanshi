package transition_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestPlanInterruptAndClose(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	st, _ := activeSessionState(t, now)

	dec, ev, cancel, err := transition.PlanInterrupt(st, "exec_1", "user")
	if err != nil || !cancel || ev == nil || len(dec.Events) != 1 || dec.Wake {
		t.Fatalf("PlanInterrupt(running) = (ev=%v, cancel=%v, wake=%v, err=%v)", ev != nil, cancel, dec.Wake, err)
	}
	if _, _, _, err := transition.PlanInterrupt(st, "missing", "user"); !errors.Is(err, transition.ErrNotFound) {
		t.Fatalf("PlanInterrupt(missing) err = %v, want ErrNotFound", err)
	}

	// Idle retention must not close while an active schedule exists.
	if err := st.Apply(&v1.Event{
		Id: "ev4", SessionId: "ses_1", Seq: 4, Time: timestamppb.New(now),
		Payload: &v1.Event_ScheduleCreated{ScheduleCreated: &v1.ScheduleCreated{
			ScheduleId: "s1",
			DueAt:      timestamppb.New(now.Add(time.Hour)),
			By:         "end_user",
			Input:      []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "wake"}}}},
		}},
	}); err != nil {
		t.Fatalf("Apply schedule: %v", err)
	}
	closeDec, interrupted := transition.PlanClose(st, "retention", "idle")
	if len(closeDec.Events) != 0 || len(interrupted) != 0 {
		t.Fatalf("PlanClose(retention/idle with active schedule) emitted %d events", len(closeDec.Events))
	}

	closeDec, interrupted = transition.PlanClose(st, "user", "done")
	if len(interrupted) != 1 || len(closeDec.Events) != 2 || !closeDec.Wake {
		t.Fatalf("PlanClose(user) = (interrupted=%d, events=%d, wake=%v)", len(interrupted), len(closeDec.Events), closeDec.Wake)
	}
}

func TestValidateInputAndStructuredContext(t *testing.T) {
	if err := transition.ValidateInputID(strings.Repeat("a", transition.MaxInputIDLen+1)); !errors.Is(err, transition.ErrInvalid) {
		t.Fatalf("overlong input_id err = %v, want ErrInvalid", err)
	}
	if err := transition.ValidateInputID(session.ScheduleInputID("s1", time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))); !errors.Is(err, transition.ErrInvalid) {
		t.Fatalf("reserved schedule input_id err = %v, want ErrInvalid", err)
	}
	onlyCtx := []*v1.ContentBlock{{Kind: &v1.ContentBlock_Context{Context: &v1.StructuredContext{SchemaUri: "urn:x"}}}}
	if err := transition.ValidateStructuredContext(onlyCtx); !errors.Is(err, transition.ErrInvalid) {
		t.Fatalf("standalone structured context err = %v, want ErrInvalid", err)
	}
	valid := append(onlyCtx, &v1.ContentBlock{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hi"}}})
	if err := transition.ValidateStructuredContext(valid); err != nil {
		t.Fatalf("valid structured context err = %v", err)
	}
}

func TestApprovalAndUnknownEffectTransitions(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	st, _ := activeSessionState(t, now)
	for _, ev := range []*v1.Event{
		{
			Id: "ev4", SessionId: "ses_1", Seq: 4, Time: timestamppb.New(now),
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId:        "exec_1",
				ProposalId:    "p1",
				ExecEpoch:     2,
				StateRev:      1,
				ConsumedSeq:   3,
				EffectIds:     []string{"eff_1", "eff_2"},
				ControlKind:   v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
				WaitEffectIds: []string{"eff_1", "eff_2"},
			}},
		},
		{
			Id: "ev5", SessionId: "ses_1", Seq: 5, Time: timestamppb.New(now),
			Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
				ExecId:    "exec_1",
				ExecEpoch: 2,
				EffectId:  "eff_1",
				Deadline:  timestamppb.New(now.Add(time.Minute)),
			}},
		},
		{
			Id: "ev6", SessionId: "ses_1", Seq: 6, Time: timestamppb.New(now),
			Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId:          "eff_2",
				AdapterId:         "adapter_1",
				CapabilityVersion: "1",
				DispatchEpoch:     2,
				DeliveryNo:        1,
			}},
		},
	} {
		if err := st.Apply(ev); err != nil {
			t.Fatalf("Apply(%d): %v", ev.Seq, err)
		}
	}

	if idemp, _, err := transition.ValidateApprovalDecision(st, "eff_1", "", false, "timeout", now); err == nil || idemp {
		t.Fatalf("early timeout must conflict, got idemp=%v err=%v", idemp, err)
	}
	if idemp, a, err := transition.ValidateApprovalDecision(st, "eff_1", "", true, "alice", now); err != nil || idemp || a == nil {
		t.Fatalf("valid approve = (idemp=%v, a=%v, err=%v)", idemp, a != nil, err)
	}
	denyDec := transition.PlanApprovalDecision(st, "exec_1", "exec_1", "eff_1", false, "timeout")
	if len(denyDec.Events) != 2 || !denyDec.Wake || denyDec.Events[1].GetEffectCancelRequested().GetReason() != "approval_timeout" {
		t.Fatalf("PlanApprovalDecision(timeout) = %+v", denyDec)
	}

	unkDec, err := transition.PlanUnknownEffect(st, storage.Effect{
		Key:              storage.Key{SessionID: "ses_1", EffectID: "eff_2"},
		ExecID:           "exec_1",
		OutcomeKnowledge: storage.EffectUnknown,
		DispatchEpoch:    2,
	}, "fact_1")
	if err != nil || !unkDec.Wake || len(unkDec.Events) != 1 || unkDec.Events[0].GetEffectEvidenceRecorded().GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN {
		t.Fatalf("PlanUnknownEffect = (%+v, %v)", unkDec, err)
	}
}

func TestBuiltinEffectParamDecoders(t *testing.T) {
	ip, err := transition.DecodeInteractionEffectParams(`{"deadline":"2027-01-01T00:00:00Z"}`, "alice")
	if err != nil || ip.Kind != "interaction" || ip.Version != 1 || len(ip.ResponderScope) != 1 || ip.ResponderScope[0] != "alice" {
		t.Fatalf("DecodeInteractionEffectParams = (%+v, %v)", ip, err)
	}
	if _, err := transition.DecodeScheduleEffectParams(`{"due_at":"2027-01-01T00:00:00Z","at":"2027-01-02T00:00:00Z"}`, ""); !errors.Is(err, transition.ErrInvalid) {
		t.Fatalf("conflicting schedule at/due_at err = %v, want ErrInvalid", err)
	}
	sp, err := transition.DecodeScheduleEffectParams(`{"at":"10m","text":"ping"}`, "s1")
	if err != nil || sp.Action != "create" || sp.ScheduleID != "s1" || sp.RawDueAt != "10m" || sp.By != "service" {
		t.Fatalf("DecodeScheduleEffectParams = (%+v, %v)", sp, err)
	}
	if _, err := transition.DecodeCancelEffectTarget(`{"target_effect_id":"e2"}`, "e1", ""); !errors.Is(err, transition.ErrInvalid) {
		t.Fatalf("conflicting cancel target err = %v, want ErrInvalid", err)
	}
	if tid, err := transition.DecodeCancelEffectTarget(`{"target_effect_id":"e2"}`, "", "fallback"); err != nil || tid != "e2" {
		t.Fatalf("DecodeCancelEffectTarget = (%q, %v), want e2", tid, err)
	}
}
