package nodesdk

import (
	"slices"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// PendingKind classifies an item awaiting user action in a v2 Session.
type PendingKind string

const (
	// PendingInteraction represents an open generic Interaction awaiting RespondInteraction.
	PendingInteraction PendingKind = "interaction"
	// PendingApproval represents an ApprovalRequested effect awaiting DecideApproval.
	PendingApproval PendingKind = "approval"
)

// PendingItem describes an open approval or interaction in a v2 Session.
type PendingItem struct {
	Kind          PendingKind
	SessionID     string
	ExecID        string
	EffectID      string
	InteractionID string
	Interaction   *v2.InteractionOpened
	Summary       string
	Deadline      time.Time
}

// PendingTracker tracks open approvals and interactions for a single Session
// using pure yanshi.v2 events. Not safe for concurrent use.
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

// OnEvent updates open approvals and interactions from a single v2 event.
func (t *PendingTracker) OnEvent(e *v2.Event) {
	if t.approvals == nil {
		t.approvals = map[string]PendingItem{}
	}
	if t.interactions == nil {
		t.interactions = map[string]PendingItem{}
	}
	switch p := e.GetPayload().(type) {
	case *v2.Event_ApprovalRequested:
		m := p.ApprovalRequested
		t.approvals[m.GetEffectId()] = PendingItem{
			Kind:      PendingApproval,
			SessionID: t.sessionID,
			ExecID:    m.GetExecId(),
			EffectID:  m.GetEffectId(),
			Summary:   m.GetSummary(),
			Deadline:  m.GetDeadline().AsTime(),
		}
	case *v2.Event_ApprovalDecided:
		delete(t.approvals, p.ApprovalDecided.GetEffectId())
	case *v2.Event_InteractionOpened:
		m := p.InteractionOpened
		t.interactions[m.GetInteractionId()] = PendingItem{
			Kind:          PendingInteraction,
			SessionID:     t.sessionID,
			ExecID:        m.GetExecId(),
			InteractionID: m.GetInteractionId(),
			Interaction:   m,
			Deadline:      m.GetDeadline().AsTime(),
		}
	case *v2.Event_InteractionResponded:
		delete(t.interactions, p.InteractionResponded.GetInteractionId())
	case *v2.Event_SessionClosed:
		clear(t.approvals)
		clear(t.interactions)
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
