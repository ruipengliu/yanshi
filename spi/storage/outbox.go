package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// OutboxKind identifies the category of a metadata-only outbox envelope.
type OutboxKind string

const (
	OutboxExecutionCompleted         OutboxKind = "execution_completed"
	OutboxExecutionFailed            OutboxKind = "execution_failed"
	OutboxApprovalRequested          OutboxKind = "approval_requested"
	OutboxSessionClosed              OutboxKind = "session_closed"
	OutboxSessionDeleted             OutboxKind = "session_deleted"
	OutboxInteractionPending         OutboxKind = "interaction_pending"
	OutboxEffectUnknown              OutboxKind = "effect_unknown"
	OutboxEffectReconciled           OutboxKind = "effect_reconciled"
	OutboxEffectReconciledAfterClose OutboxKind = "effect_reconciled_after_close"
	OutboxOutputDelivered            OutboxKind = "output_delivered"
	OutboxOutputBlocked              OutboxKind = "output_blocked"
)

// OutboxEnvelope is the public metadata-only outbox envelope committed atomically
// with EventLog writes or session deletions.
type OutboxEnvelope struct {
	EnvelopeID        string     `json:"envelope_id"`
	BusinessLine      string     `json:"business_line"`
	EndUser           string     `json:"end_user,omitempty"`
	SessionID         string     `json:"session_id"`
	Seq               uint64     `json:"seq,omitempty"`
	Kind              OutboxKind `json:"kind"`
	ExecID            string     `json:"exec_id,omitempty"`
	CallID            string     `json:"call_id,omitempty"`
	TargetID          string     `json:"target_id,omitempty"`
	TargetVersion     string     `json:"target_version,omitempty"`
	Reason            string     `json:"reason,omitempty"`
	DeletionRequestID string     `json:"deletion_request_id,omitempty"`
	ProposalID        string     `json:"proposal_id,omitempty"`
	EffectID          string     `json:"effect_id,omitempty"`
}

// OutboxID derives the deterministic envelope identity for (sessionID, seq, kind).
func OutboxID(sessionID string, seq uint64, kind OutboxKind) string {
	h := sha256.Sum256([]byte(fmt.Sprintf("%d:%s:%d:%s", len(sessionID), sessionID, seq, kind)))
	return "out_" + hex.EncodeToString(h[:])
}

// ValidateOutboxEnvelope checks envelope identity, encoding, and kind-specific fields.
func ValidateOutboxEnvelope(e OutboxEnvelope) error {
	if e.SessionID == "" || e.EnvelopeID != OutboxID(e.SessionID, e.Seq, e.Kind) {
		return fmt.Errorf("outbox: invalid envelope identity")
	}
	for _, s := range []string{e.BusinessLine, e.EndUser, e.SessionID, e.ExecID, e.CallID, e.TargetID, e.TargetVersion, e.Reason, e.DeletionRequestID, e.ProposalID, e.EffectID} {
		if !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
			return fmt.Errorf("outbox: invalid text encoding")
		}
	}
	switch e.Kind {
	case OutboxSessionDeleted:
		if e.Seq != 0 || e.EndUser != "" || e.ExecID != "" || e.CallID != "" || e.TargetID != "" || e.TargetVersion != "" ||
			e.ProposalID != "" || e.EffectID != "" {
			return fmt.Errorf("outbox: deletion contains event identity")
		}
	case OutboxExecutionCompleted, OutboxExecutionFailed, OutboxApprovalRequested, OutboxSessionClosed,
		OutboxEffectUnknown, OutboxEffectReconciled, OutboxEffectReconciledAfterClose, OutboxInteractionPending:
		if e.Seq == 0 || e.Reason != "" || e.DeletionRequestID != "" || e.ProposalID != "" || e.EffectID != "" {
			return fmt.Errorf("outbox: invalid ordinary envelope")
		}
	case OutboxOutputDelivered:
		if e.Seq == 0 || e.ExecID == "" || e.ProposalID == "" || e.EffectID == "" ||
			e.CallID != "" || e.Reason != "" || e.DeletionRequestID != "" {
			return fmt.Errorf("outbox: invalid output_delivered envelope")
		}
	case OutboxOutputBlocked:
		if e.Seq == 0 || e.ExecID == "" || e.Reason == "" ||
			e.CallID != "" || e.DeletionRequestID != "" {
			return fmt.Errorf("outbox: invalid output_blocked envelope")
		}
	default:
		return fmt.Errorf("outbox: unknown kind")
	}
	return nil
}

// OutboxRequest describes a safe-watermark outbox read or head query.
type OutboxRequest struct {
	BusinessLine string
	After        string
	Kinds        []OutboxKind
	Limit        int
}

// Normalize validates and canonicalizes an OutboxRequest.
func (r OutboxRequest) Normalize() (OutboxRequest, error) {
	if r.BusinessLine == "" || r.Limit < 0 || r.Limit > 1000 {
		return r, ErrInvalid
	}
	if r.Limit == 0 {
		r.Limit = 100
	}
	r.Kinds = slices.Clone(r.Kinds)
	if len(r.Kinds) == 0 {
		r.Kinds = []OutboxKind{
			OutboxExecutionCompleted, OutboxExecutionFailed,
			OutboxApprovalRequested, OutboxSessionClosed, OutboxSessionDeleted,
		}
	}
	for _, k := range r.Kinds {
		switch k {
		case OutboxExecutionCompleted, OutboxExecutionFailed, OutboxApprovalRequested, OutboxSessionClosed, OutboxSessionDeleted,
			OutboxEffectUnknown, OutboxEffectReconciled, OutboxEffectReconciledAfterClose, OutboxInteractionPending,
			OutboxOutputDelivered, OutboxOutputBlocked:
		default:
			return r, ErrInvalid
		}
	}
	slices.Sort(r.Kinds)
	r.Kinds = slices.Compact(r.Kinds)
	return r, nil
}

// ValidOutboxCursorSize enforces bounded cursor token lengths.
func ValidOutboxCursorSize(cursor string) bool { return len(cursor) > 0 && len(cursor) <= 4096 }

// OutboxPage is a batch of safe-watermark outbox rows and the opaque next cursor.
type OutboxPage struct {
	Events []OutboxEnvelope `json:"events"`
	Next   string           `json:"next"`
}

// Validate checks that every envelope in the page matches the normalized request.
func (p OutboxPage) Validate(r OutboxRequest) error {
	if !ValidOutboxCursorSize(p.Next) || len(p.Events) > r.Limit {
		return errors.New("outbox: invalid reader page")
	}
	for _, e := range p.Events {
		if e.BusinessLine != r.BusinessLine || !slices.Contains(r.Kinds, e.Kind) {
			return errors.New("outbox: unexpected envelope scope")
		}
		if err := ValidateOutboxEnvelope(e); err != nil {
			return err
		}
	}
	return nil
}

// OutboxStats reports outbox retention and safe-watermark lag metrics.
type OutboxStats struct {
	WatermarkLag      uint64
	OldestTransaction time.Duration
	Rows              int64
	Bytes             int64
}

// OutboxReader reads envelopes strictly below the safe watermark and establishes recovery heads.
type OutboxReader interface {
	Read(ctx context.Context, req OutboxRequest) (OutboxPage, error)
	Head(ctx context.Context, req OutboxRequest) (string, error)
	Subscribe(businessLine string) (<-chan struct{}, func())
}

// OutboxMaintainer records safe-watermark checkpoints and prunes expired outbox rows.
type OutboxMaintainer interface {
	Maintain(ctx context.Context, now func() time.Time, batch int) error
	Stats(ctx context.Context) (OutboxStats, error)
}

// OutboxStore provides transactional outbox reading, maintenance, listing,
// epoch rotation, and session cleanup (OutboxWatermark invariant).
type OutboxStore interface {
	OutboxReader
	OutboxMaintainer
	List(ctx context.Context, businessLine string) ([]OutboxEnvelope, error)
	RotateEpoch(ctx context.Context) error
	DeleteSession(ctx context.Context, sessionID string) error
}
