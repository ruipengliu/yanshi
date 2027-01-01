package storage

import (
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ValidateEventPage verifies that every event in a backfill page belongs to sid
// and carries strictly contiguous sequence numbers starting at after+1.
func ValidateEventPage(sid string, after uint64, events []*v1.Event) error {
	for i, e := range events {
		if e.GetSessionId() != sid || e.GetSeq() != after+uint64(i)+1 {
			return ErrGap
		}
	}
	return nil
}

// ExtractInputAcceptance advances InputIndexState by a single event at seq and
// returns the derived InputAcceptance record when the event records a user input.
func ExtractInputAcceptance(st InputIndexState, sid string, seq uint64, e *v1.Event) (InputIndexState, *InputAcceptance) {
	st.IndexedThroughSeq = seq
	if ts := e.GetTime(); ts != nil {
		st.UpdatedAt = ts.AsTime()
	} else {
		st.UpdatedAt = e.GetTime().AsTime()
	}
	m := e.GetInputAccepted()
	if m == nil {
		return st, nil
	}
	if !m.GetSteered() {
		st.CurrentExecID, st.CurrentExecSeq = m.GetExecId(), seq
	}
	if m.GetFromCall() != "" || m.GetInputId() == "" {
		return st, nil
	}
	kind := "requested"
	if m.GetSteered() {
		kind = "steered"
	}
	hit := InputAcceptance{
		SessionID:   sid,
		InputID:     m.GetInputId(),
		EventID:     e.GetId(),
		ExecID:      m.GetExecId(),
		Kind:        kind,
		AcceptedSeq: seq,
		CreatedAt:   st.UpdatedAt,
	}
	if hit.ExecID == st.CurrentExecID {
		hit.CausalRootSeq = st.CurrentExecSeq
	}
	return st, &hit
}

// ApplyInputPage folds a contiguous page of events into InputIndexState,
// allowing idempotent replay of already-indexed prefixes.
func ApplyInputPage(st InputIndexState, sid string, after uint64, events []*v1.Event) (InputIndexState, []InputAcceptance, error) {
	if after > st.IndexedThroughSeq {
		return st, nil, ErrGap
	}
	var rows []InputAcceptance
	for i, e := range events {
		seq := after + uint64(i) + 1
		if seq <= st.IndexedThroughSeq {
			continue
		}
		var hit *InputAcceptance
		st, hit = ExtractInputAcceptance(st, sid, seq, e)
		if hit != nil {
			rows = append(rows, *hit)
		}
	}
	return st, rows, nil
}

// InteractionChanges receives state transitions projected from committed events
// for an InteractionIndexStore implementation.
type InteractionChanges interface {
	BindRun(execID, runID string)
	Open(InteractionRecord)
	Settle(id, responseID, digest string, seq uint64, consume bool)
	Invalidate(runID, kind string, seq uint64)
}

// InteractionRequiresWatermark reports whether appending events requires an up-to-date
// interaction watermark to invalidate prior interactions atomically at commit time.
func InteractionRequiresWatermark(events []*v1.Event) bool {
	for _, e := range events {
		if e.GetInputAccepted().GetRedoOf() != "" {
			return true
		}
	}
	return false
}

// ApplyInteractionEvent projects a single event at seq onto changes.
func ApplyInteractionEvent(changes InteractionChanges, seq uint64, e *v1.Event) {
	switch p := e.GetPayload().(type) {
	case *v1.Event_ExecutionStarted:
		m := p.ExecutionStarted
		sourceRun := m.GetParentExecId()
		if sourceRun == "" {
			sourceRun = m.GetExecId()
		}
		changes.BindRun(m.GetExecId(), sourceRun)
	case *v1.Event_InteractionOpened:
		m := p.InteractionOpened
		row := InteractionRecord{
			ID:             m.GetInteractionId(),
			ExecID:         m.GetExecId(),
			Kind:           m.GetKind(),
			Version:        m.GetVersion(),
			ResponderScope: m.GetResponderScope(),
			OpenedSeq:      seq,
		}
		if m.GetDeadline() != nil {
			row.Deadline = m.GetDeadline().AsTime()
		}
		changes.Open(row)
	case *v1.Event_InteractionResponded:
		m := p.InteractionResponded
		changes.Settle(m.GetInteractionId(), m.GetResponseId(), m.GetResponseSha256(), seq, true)
	case *v1.Event_EffectCancelRequested:
		changes.Settle(p.EffectCancelRequested.GetEffectId(), "", "", seq, false)
	case *v1.Event_InputAccepted:
		if old := p.InputAccepted.GetRedoOf(); old != "" {
			changes.Invalidate(old, "", seq)
		}
	case *v1.Event_SessionClosed:
		changes.Invalidate("", "", seq)
	}
}
