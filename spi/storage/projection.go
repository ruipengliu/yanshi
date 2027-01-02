package storage

import (
	"context"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// Visibility reports deletion visibility established within a single storage
// read. Live carries only the identity verified by the same storage boundary;
// callers must compare it against the replayed session owner.
type Visibility struct {
	Deleted bool
	Live    Scope
}

// LogProjection holds a snapshot cache entry, trailing events, and visibility
// loaded in a single round-trip by a ProjectionLoader backend.
type LogProjection struct {
	Snapshot *v1.SessionSnapshot
	Events   []*v1.Event
	Visibility
}

// LogProjectionDelta separates an in-process projection anchor from the persisted
// snapshot watermark for single-RTT incremental synchronization.
type LogProjectionDelta struct {
	Events      []*v1.Event
	SnapshotSeq uint64
	AnchorOK    bool
	Deleted     bool
}

// ProjectionLoader is an optional single-RTT read extension on EventLog.
// Implementations must verify deletion tombstones atomically within the read.
type ProjectionLoader interface {
	LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (LogProjection, error)
	SyncProjection(ctx context.Context, scope Scope, afterSeq uint64) (LogProjectionDelta, error)
}

// LiveHeadReader is an optional single-RTT extension on EventLog that verifies
// the current log head, deletion tombstones, and slot ownership together.
type LiveHeadReader interface {
	CheckLiveHead(ctx context.Context, scope Scope, expected uint64) (deleted bool, err error)
}

// validateEventPage verifies that any populated session_id or seq in a page
// belongs to sid and is strictly contiguous starting at after+1. Online appends
// may leave session_id and seq unset prior to commit; populated values (such as
// committed backfill pages) must match exactly.
func validateEventPage(sid string, after uint64, events []*v1.Event) error {
	for i, e := range events {
		if e == nil {
			return ErrGap
		}
		seq := after + uint64(i) + 1
		if got := e.GetSessionId(); got != "" && got != sid {
			return ErrGap
		}
		if got := e.GetSeq(); got != 0 && got != seq {
			return ErrGap
		}
	}
	return nil
}

// extractInputAcceptance advances InputIndexState by a single event at seq and
// returns the derived InputAcceptance record when the event records a user input.
func extractInputAcceptance(st InputIndexState, sid string, seq uint64, e *v1.Event) (InputIndexState, *InputAcceptance) {
	st.IndexedThroughSeq = seq
	st.UpdatedAt = e.GetTime().AsTime()
	m := e.GetInputAccepted()
	if m == nil {
		return st, nil
	}
	if !m.GetSteered() {
		st.CurrentExecID, st.CurrentExecSeq = m.GetExecId(), seq
	}
	if m.GetInputId() == "" {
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

// ApplyInputPage validates and folds a contiguous page of events into
// InputIndexState, allowing idempotent replay of already-indexed prefixes.
func ApplyInputPage(st InputIndexState, sid string, after uint64, events []*v1.Event) (InputIndexState, []InputAcceptance, error) {
	if err := validateEventPage(sid, after, events); err != nil {
		return st, nil, err
	}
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
		st, hit = extractInputAcceptance(st, sid, seq, e)
		if hit != nil {
			rows = append(rows, *hit)
		}
	}
	return st, rows, nil
}

// InteractionApplier holds callbacks invoked when projecting interaction lifecycle events.
type InteractionApplier struct {
	BindRun    func(execID, runID string)
	Open       func(InteractionRecord)
	Settle     func(id, responseID, digest string, seq uint64, consume bool)
	Invalidate func(runID, kind string, seq uint64)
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

// ApplyInteractionPage validates and projects a contiguous page of events onto
// applier, advancing watermark while idempotently skipping already-indexed prefixes.
func ApplyInteractionPage(applier InteractionApplier, watermark uint64, sid string, after uint64, events []*v1.Event) (uint64, error) {
	if err := validateEventPage(sid, after, events); err != nil {
		return watermark, err
	}
	if after > watermark {
		return watermark, ErrGap
	}
	for i, e := range events {
		seq := after + uint64(i) + 1
		if seq <= watermark {
			continue
		}
		applyInteractionEvent(applier, seq, e)
		watermark = seq
	}
	return watermark, nil
}

// applyInteractionEvent projects a single event at seq onto applier.
func applyInteractionEvent(applier InteractionApplier, seq uint64, e *v1.Event) {
	switch p := e.GetPayload().(type) {
	case *v1.Event_ExecutionStarted:
		if applier.BindRun == nil {
			return
		}
		m := p.ExecutionStarted
		sourceRun := m.GetParentExecId()
		if sourceRun == "" {
			sourceRun = m.GetExecId()
		}
		applier.BindRun(m.GetExecId(), sourceRun)
	case *v1.Event_EffectDispatched:
		if applier.Open == nil {
			return
		}
		m := p.EffectDispatched
		inter := m.GetInteraction()
		if inter == nil {
			return
		}
		row := InteractionRecord{
			ID:             m.GetEffectId(),
			ExecID:         inter.GetExecId(),
			Kind:           inter.GetKind(),
			Version:        inter.GetVersion(),
			ResponderScope: inter.GetResponderScope(),
			OpenedSeq:      seq,
		}
		if inter.GetDeadline() != nil {
			row.Deadline = inter.GetDeadline().AsTime()
		}
		applier.Open(row)
	case *v1.Event_EffectEvidenceRecorded:
		if applier.Settle == nil {
			return
		}
		m := p.EffectEvidenceRecorded
		if m.GetKind() != v1.EffectKind_EFFECT_KIND_INTERACTION {
			return
		}
		applier.Settle(m.GetEffectId(), m.GetReceiverReceiptId(), m.GetEvidenceSha256(), seq, true)
	case *v1.Event_EffectCancelRequested:
		if applier.Settle == nil {
			return
		}
		applier.Settle(p.EffectCancelRequested.GetEffectId(), "", "", seq, false)
	case *v1.Event_InputAccepted:
		if applier.Invalidate == nil {
			return
		}
		if old := p.InputAccepted.GetRedoOf(); old != "" {
			applier.Invalidate(old, "", seq)
		}
	case *v1.Event_SessionClosed:
		if applier.Invalidate == nil {
			return
		}
		applier.Invalidate("", "", seq)
	}
}
