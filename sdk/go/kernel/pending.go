package kernel

import (
	"cmp"
	"slices"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// PendingKind classifies an item awaiting user action in a Session.
type PendingKind string

const (
	// PendingInteraction represents an open generic Interaction awaiting RespondInteraction.
	PendingInteraction PendingKind = "interaction"
	// PendingApproval represents an ApprovalRequested effect awaiting DecideApproval.
	PendingApproval PendingKind = "approval"
)

// PendingItem describes an open approval or interaction in a Session.
type PendingItem struct {
	Kind          PendingKind
	SessionID     string
	ExecID        string
	EffectID      string
	InteractionID string
	Interaction   *v1.InteractionDisclosure
	Summary       string
	Deadline      time.Time
}

// PendingTracker tracks open approvals and interactions for a single Session
// using pure yanshi.v1 events. Not safe for concurrent use.
type PendingTracker struct {
	sessionID    string
	approvals    map[string]PendingItem
	interactions map[string]PendingItem
}

// NewPendingTracker creates a tracker bound to sessionID.
func NewPendingTracker(sessionID string) *PendingTracker {
	return &PendingTracker{
		sessionID:    sessionID,
		approvals:    map[string]PendingItem{},
		interactions: map[string]PendingItem{},
	}
}

// OnEvent updates open approvals and interactions from a single event.
func (t *PendingTracker) OnEvent(e *v1.Event) {
	if e == nil {
		return
	}
	if sid := e.GetSessionId(); sid != "" && sid != t.sessionID {
		return
	}
	if t.approvals == nil {
		t.approvals = map[string]PendingItem{}
	}
	if t.interactions == nil {
		t.interactions = map[string]PendingItem{}
	}
	switch p := e.GetPayload().(type) {
	case *v1.Event_ApprovalRequested:
		m := p.ApprovalRequested
		t.approvals[m.GetEffectId()] = PendingItem{
			Kind:      PendingApproval,
			SessionID: t.sessionID,
			ExecID:    cmp.Or(m.GetExecId(), e.GetEnvelope().GetExecId()),
			EffectID:  m.GetEffectId(),
			Summary:   m.GetSummary(),
			Deadline:  m.GetDeadline().AsTime(),
		}
	case *v1.Event_ApprovalDecided:
		delete(t.approvals, p.ApprovalDecided.GetEffectId())
	case *v1.Event_EffectDispatched:
		m := p.EffectDispatched
		if inter := m.GetInteraction(); inter != nil {
			t.interactions[m.GetEffectId()] = PendingItem{
				Kind:          PendingInteraction,
				SessionID:     t.sessionID,
				ExecID:        cmp.Or(inter.GetExecId(), e.GetEnvelope().GetExecId()),
				EffectID:      m.GetEffectId(),
				InteractionID: m.GetEffectId(),
				Interaction:   inter,
				Deadline:      inter.GetDeadline().AsTime(),
			}
		}
	case *v1.Event_EffectCancelRequested:
		id := p.EffectCancelRequested.GetEffectId()
		delete(t.approvals, id)
		delete(t.interactions, id)
	case *v1.Event_EffectEvidenceRecorded:
		m := p.EffectEvidenceRecorded
		if m.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION ||
			(m.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED &&
				m.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING) {
			delete(t.approvals, m.GetEffectId())
			delete(t.interactions, m.GetEffectId())
		}
	case *v1.Event_ExecutionInterrupted:
		t.deleteByExec(p.ExecutionInterrupted.GetExecId())
	case *v1.Event_ProposalAccepted:
		if p.ProposalAccepted.GetControlKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL {
			t.deleteByExec(p.ProposalAccepted.GetExecId())
		}
	case *v1.Event_InputAccepted:
		if redoOf := p.InputAccepted.GetRedoOf(); redoOf != "" {
			t.deleteByExec(redoOf)
		}
	case *v1.Event_SessionClosed:
		clear(t.approvals)
		clear(t.interactions)
	}
}

func (t *PendingTracker) deleteByExec(execID string) {
	if execID == "" {
		return
	}
	for id, item := range t.approvals {
		if item.ExecID == "" || item.ExecID == execID {
			delete(t.approvals, id)
		}
	}
	for id, item := range t.interactions {
		if item.ExecID == "" || item.ExecID == execID {
			delete(t.interactions, id)
		}
	}
}

// Items returns all pending approvals and interactions in deterministic order.
func (t *PendingTracker) Items() []PendingItem {
	out := make([]PendingItem, 0, len(t.approvals)+len(t.interactions))
	for _, item := range t.approvals {
		out = append(out, item)
	}
	for _, item := range t.interactions {
		out = append(out, item)
	}
	slices.SortFunc(out, func(a, b PendingItem) int {
		if a.Kind != b.Kind {
			return strings.Compare(string(a.Kind), string(b.Kind))
		}
		if a.Kind == PendingApproval {
			return strings.Compare(a.EffectID, b.EffectID)
		}
		return strings.Compare(a.InteractionID, b.InteractionID)
	})
	return out
}
