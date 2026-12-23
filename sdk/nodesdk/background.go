package nodesdk

import (
	"slices"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// PendingEffect describes a dispatched side effect whose outcome has not yet been settled.
type PendingEffect struct {
	EffectID   string
	AdapterID  string
	Capability string
	Recipient  string
}

// PendingEffects tracks in-flight dispatched effects across a v2 event stream.
// Feed events from seq 1 onward. Not safe for concurrent use; drive from SessionHandler.
type PendingEffects struct {
	open map[string]PendingEffect
}

// OnEvent updates the pending effect map from a single v2 Session event.
func (p *PendingEffects) OnEvent(e *v2.Event) {
	if p.open == nil {
		p.open = map[string]PendingEffect{}
	}
	switch ev := e.GetPayload().(type) {
	case *v2.Event_EffectDispatched:
		m := ev.EffectDispatched
		p.open[m.GetEffectId()] = PendingEffect{
			EffectID:   m.GetEffectId(),
			AdapterID:  m.GetAdapterId(),
			Capability: m.GetCapabilityVersion(),
			Recipient:  m.GetRecipient(),
		}
	case *v2.Event_EffectEvidenceRecorded:
		m := ev.EffectEvidenceRecorded
		switch m.GetOutcomeKnowledge() {
		case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
			v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED,
			v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW:
			delete(p.open, m.GetEffectId())
		}
	case *v2.Event_EffectCancelRequested:
		// Keep in list until evidence confirms settlement or cancellation before dispatch.
	case *v2.Event_SessionClosed:
		clear(p.open)
	}
}

// Items returns all unsettled dispatched effects sorted by EffectID.
func (p *PendingEffects) Items() []PendingEffect {
	out := make([]PendingEffect, 0, len(p.open))
	for _, item := range p.open {
		out = append(out, item)
	}
	slices.SortFunc(out, func(a, b PendingEffect) int {
		return strings.Compare(a.EffectID, b.EffectID)
	})
	return out
}
