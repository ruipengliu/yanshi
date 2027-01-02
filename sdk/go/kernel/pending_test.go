package kernel

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestPendingTrackerLifecycleAndSessionFilter(t *testing.T) {
	dl := time.Unix(1800000000, 0).UTC()
	tr := NewPendingTracker("s1")
	tr.OnEvent(nil)

	// Events from other sessions must be ignored.
	tr.OnEvent(&v1.Event{
		SessionId: "s2",
		Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
			ExecId: "e1", EffectId: "eff-other", Summary: "wrong session", Deadline: timestamppb.New(dl),
		}},
	})
	if len(tr.Items()) != 0 {
		t.Fatalf("expected foreign session event ignored, got %+v", tr.Items())
	}

	// Events for this session and events without session_id both apply; verify deterministic Items ordering.
	tr.OnEvent(&v1.Event{
		SessionId: "s1",
		Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
			ExecId: "e1", EffectId: "app-b", Summary: "b", Deadline: timestamppb.New(dl),
		}},
	})
	tr.OnEvent(&v1.Event{
		Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
			ExecId: "e1", EffectId: "app-a", Summary: "a", Deadline: timestamppb.New(dl),
		}},
	})
	tr.OnEvent(&v1.Event{
		SessionId: "s1",
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "int-1",
			Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{
				ExecId: "e1", Kind: "form", Version: 1, Deadline: timestamppb.New(dl),
			}},
		}},
	})
	items := tr.Items()
	if len(items) != 3 ||
		items[0].Kind != PendingApproval || items[0].EffectID != "app-a" ||
		items[1].Kind != PendingApproval || items[1].EffectID != "app-b" ||
		items[2].Kind != PendingInteraction || items[2].InteractionID != "int-1" || !items[2].Deadline.Equal(dl) {
		t.Fatalf("unexpected items: %+v", items)
	}

	// PENDING non-interaction evidence must not clear pending items; terminal evidence, decisions, and cancellations clear them precisely.
	tr.OnEvent(&v1.Event{
		SessionId: "s1",
		Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "app-a", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING,
		}},
	})
	if len(tr.Items()) != 3 {
		t.Fatalf("pending evidence should not clear item: %+v", tr.Items())
	}
	tr.OnEvent(&v1.Event{
		SessionId: "s1",
		Payload:   &v1.Event_ApprovalDecided{ApprovalDecided: &v1.ApprovalDecided{EffectId: "app-a", Approved: true}},
	})
	tr.OnEvent(&v1.Event{
		SessionId: "s1",
		Payload:   &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: "app-b"}},
	})
	tr.OnEvent(&v1.Event{
		SessionId: "s1",
		Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "int-1", Kind: v1.EffectKind_EFFECT_KIND_INTERACTION,
		}},
	})
	if len(tr.Items()) != 0 {
		t.Fatalf("expected all cleared, got %+v", tr.Items())
	}
}

func TestPendingTrackerExecScopedCleanupRules(t *testing.T) {
	seed := func(tr *PendingTracker) {
		for _, execID := range []string{"e1", "e2"} {
			tr.OnEvent(&v1.Event{
				SessionId: "s1",
				Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
					ExecId: execID, EffectId: "app-" + execID,
				}},
			})
			tr.OnEvent(&v1.Event{
				SessionId: "s1",
				Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
					EffectId: "int-" + execID,
					Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{
						ExecId: execID, Kind: "confirm",
					}},
				}},
			})
		}
	}
	assertOnlyExec := func(t *testing.T, tr *PendingTracker, wantExec string) {
		t.Helper()
		items := tr.Items()
		if len(items) != 2 || items[0].ExecID != wantExec || items[1].ExecID != wantExec {
			t.Fatalf("expected only %s items remaining, got %+v", wantExec, items)
		}
	}

	t.Run("execution_interrupted", func(t *testing.T) {
		tr := NewPendingTracker("s1")
		seed(tr)
		tr.OnEvent(&v1.Event{
			SessionId: "s1",
			Payload:   &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "e1"}},
		})
		assertOnlyExec(t, tr, "e2")
	})

	t.Run("proposal_accepted_fail_only", func(t *testing.T) {
		tr := NewPendingTracker("s1")
		seed(tr)
		tr.OnEvent(&v1.Event{
			SessionId: "s1",
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: "e1", ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
			}},
		})
		if len(tr.Items()) != 4 {
			t.Fatalf("non-FAIL proposal should not clear pending items: %+v", tr.Items())
		}
		tr.OnEvent(&v1.Event{
			SessionId: "s1",
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: "e1", ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
			}},
		})
		assertOnlyExec(t, tr, "e2")
	})

	t.Run("input_accepted_redo_of", func(t *testing.T) {
		tr := NewPendingTracker("s1")
		seed(tr)
		tr.OnEvent(&v1.Event{
			SessionId: "s1",
			Payload:   &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e3"}},
		})
		if len(tr.Items()) != 4 {
			t.Fatalf("normal input without RedoOf should not clear items: %+v", tr.Items())
		}
		tr.OnEvent(&v1.Event{
			SessionId: "s1",
			Payload:   &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e3", RedoOf: "e1"}},
		})
		assertOnlyExec(t, tr, "e2")
	})

	t.Run("session_closed", func(t *testing.T) {
		tr := NewPendingTracker("s1")
		seed(tr)
		tr.OnEvent(&v1.Event{
			SessionId: "s1",
			Payload:   &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{Reason: "done"}},
		})
		if len(tr.Items()) != 0 {
			t.Fatalf("expected session closed to clear all items, got %+v", tr.Items())
		}
	})
}

func TestPendingTrackerPublicStreamEmptyExecIDCleanup(t *testing.T) {
	// Verify Envelope.ExecId fallback: preserve ExecId from the envelope when omitted in the payload.
	t.Run("envelope_exec_id_fallback", func(t *testing.T) {
		tr := NewPendingTracker("s1")
		tr.OnEvent(&v1.Event{
			SessionId: "s1",
			Envelope:  &v1.EventEnvelope{ExecId: "e-env"},
			Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
				EffectId: "app-env",
			}},
		})
		tr.OnEvent(&v1.Event{
			SessionId: "s1",
			Envelope:  &v1.EventEnvelope{ExecId: "e-env"},
			Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId:   "int-env",
				Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{Kind: "form"}},
			}},
		})
		items := tr.Items()
		if len(items) != 2 || items[0].ExecID != "e-env" || items[1].ExecID != "e-env" {
			t.Fatalf("expected envelope exec_id fallback, got %+v", items)
		}
	})

	// The public interactions.v1 stream strips InteractionDisclosure.ExecId (empty string);
	// since a session has at most one active execution, terminal events must cleanly clear pending interactions without ExecId.
	seedPublicInteraction := func(tr *PendingTracker) {
		tr.OnEvent(&v1.Event{
			SessionId: "s1",
			Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId:   "int-public",
				Disclosure: &v1.EffectDispatched_Interaction{Interaction: &v1.InteractionDisclosure{Kind: "confirm"}},
			}},
		})
	}

	for _, tc := range []struct {
		name  string
		event *v1.Event
	}{
		{
			name: "execution_interrupted",
			event: &v1.Event{
				SessionId: "s1",
				Payload:   &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "e1"}},
			},
		},
		{
			name: "proposal_accepted_fail",
			event: &v1.Event{
				SessionId: "s1",
				Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
					ExecId: "e1", ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
				}},
			},
		},
		{
			name: "input_accepted_redo_of",
			event: &v1.Event{
				SessionId: "s1",
				Payload:   &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "e2", RedoOf: "e1"}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := NewPendingTracker("s1")
			seedPublicInteraction(tr)
			if len(tr.Items()) != 1 || tr.Items()[0].ExecID != "" {
				t.Fatalf("expected one public interaction with empty ExecID, got %+v", tr.Items())
			}
			tr.OnEvent(tc.event)
			if len(tr.Items()) != 0 {
				t.Fatalf("expected public interaction cleared by %s, got %+v", tc.name, tr.Items())
			}
		})
	}
}
