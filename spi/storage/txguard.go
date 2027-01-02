package storage

import (
	"context"
	"fmt"
	"sync/atomic"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

type sessionTxCtxKey struct{}

// InSessionTx reports whether ctx is bound to an active single-session transaction.
func InSessionTx(ctx context.Context) bool {
	return ctx != nil && ctx.Value(sessionTxCtxKey{}) != nil
}

// RequireOutsideSessionTx fails closed if ctx is already bound to an active
// single-session transaction.
func RequireOutsideSessionTx(ctx context.Context) error {
	if InSessionTx(ctx) {
		return fmt.Errorf("%w: nested session transaction", ErrInvalid)
	}
	return nil
}

// EnterSessionTxContext binds ctx to an active single-session transaction and
// fails closed if a nested Transact call is attempted on the same context.
func EnterSessionTxContext(ctx context.Context, sessionID string) (context.Context, error) {
	if sessionID == "" {
		return nil, fmt.Errorf("%w: empty session_id", ErrInvalid)
	}
	if err := RequireOutsideSessionTx(ctx); err != nil {
		return nil, err
	}
	return context.WithValue(ctx, sessionTxCtxKey{}, sessionID), nil
}

// GuardSessionView wraps a read-only SessionView so leaked handles fail closed
// immediately after the Transact callback returns.
func GuardSessionView(closed *atomic.Bool, view SessionView) SessionView {
	return guardedSessionView{closed: closed, view: view}
}

type guardedSessionView struct {
	closed *atomic.Bool
	view   SessionView
}

func (g guardedSessionView) checkOpen() error {
	if g.closed == nil || g.closed.Load() || g.view == nil {
		return fmt.Errorf("%w: session transaction closed", ErrInvalid)
	}
	return nil
}

func (g guardedSessionView) Scope() Scope {
	if g.view == nil {
		return Scope{}
	}
	return g.view.Scope()
}

func (g guardedSessionView) LoadProjection(ctx context.Context, includeSnapshot, skipIfDeleted bool) (LogProjection, error) {
	if err := g.checkOpen(); err != nil {
		return LogProjection{}, err
	}
	return g.view.LoadProjection(ctx, includeSnapshot, skipIfDeleted)
}

func (g guardedSessionView) SyncProjection(ctx context.Context, afterSeq uint64) (LogProjectionDelta, error) {
	if err := g.checkOpen(); err != nil {
		return LogProjectionDelta{}, err
	}
	return g.view.SyncProjection(ctx, afterSeq)
}

func (g guardedSessionView) ReadEvents(ctx context.Context, after uint64, limit int) ([]*v1.Event, error) {
	if err := g.checkOpen(); err != nil {
		return nil, err
	}
	return g.view.ReadEvents(ctx, after, limit)
}

func (g guardedSessionView) GetEffect(ctx context.Context, effectID string) (Effect, error) {
	if err := g.checkOpen(); err != nil {
		return Effect{}, err
	}
	return g.view.GetEffect(ctx, effectID)
}

func (g guardedSessionView) GetEffectReceipt(ctx context.Context, effectID, receiptID string) (EffectReceipt, bool, error) {
	if err := g.checkOpen(); err != nil {
		return EffectReceipt{}, false, err
	}
	return g.view.GetEffectReceipt(ctx, effectID, receiptID)
}

func (g guardedSessionView) GetProposalReceipt(ctx context.Context, proposalID string) (ProposalReceipt, error) {
	if err := g.checkOpen(); err != nil {
		return ProposalReceipt{}, err
	}
	return g.view.GetProposalReceipt(ctx, proposalID)
}

func (g guardedSessionView) LookupInteraction(ctx context.Context, interactionID string, throughSeq uint64) (InteractionRecord, error) {
	if err := g.checkOpen(); err != nil {
		return InteractionRecord{}, err
	}
	return g.view.LookupInteraction(ctx, interactionID, throughSeq)
}

func (g guardedSessionView) Blocked(ctx context.Context, owner Scope) (bool, error) {
	if err := g.checkOpen(); err != nil {
		return false, err
	}
	if owner.SessionID != "" && owner.SessionID != g.Scope().SessionID {
		return false, fmt.Errorf("%w: blocked scope mismatch", ErrInvalid)
	}
	return g.view.Blocked(ctx, owner)
}

func (g guardedSessionView) ArchiveSegments(ctx context.Context) ([]ArchiveSegment, error) {
	if err := g.checkOpen(); err != nil {
		return nil, err
	}
	return g.view.ArchiveSegments(ctx)
}

func (g guardedSessionView) GetArtifactMeta(ctx context.Context, artifactID string) (*ArtifactMeta, error) {
	if err := g.checkOpen(); err != nil {
		return nil, err
	}
	return g.view.GetArtifactMeta(ctx, artifactID)
}

// resolveCommitScope validates and resolves the effective owner scope for a
// SessionCommit against the transaction's initial scope.
func resolveCommitScope(txScope, commitScope Scope) (Scope, error) {
	if err := txScope.Validate(); err != nil {
		return Scope{}, err
	}
	if commitScope == (Scope{}) {
		return txScope, nil
	}
	if err := commitScope.Validate(); err != nil {
		return Scope{}, err
	}
	if commitScope.SessionID != txScope.SessionID || (txScope.EndUser != "" && commitScope != txScope) {
		return Scope{}, fmt.Errorf("%w: commit scope mismatch", ErrInvalid)
	}
	return commitScope, nil
}

// ValidateSessionCommit validates structural ownership constraints on a
// declarative SessionCommit before any backend write is issued and returns
// the resolved effective owner Scope.
func ValidateSessionCommit(scope Scope, c SessionCommit) (Scope, error) {
	scope, err := resolveCommitScope(scope, c.Scope)
	if err != nil {
		return Scope{}, err
	}
	if c.Wake != nil {
		if len(c.Events) == 0 {
			return Scope{}, fmt.Errorf("%w: wake requires events", ErrInvalid)
		}
		if err := c.Wake.Validate(); err != nil {
			return Scope{}, fmt.Errorf("%w: %w", ErrInvalid, err)
		}
	}
	if len(c.Outbox) > 0 && len(c.Events) == 0 {
		return Scope{}, fmt.Errorf("%w: outbox envelopes require events", ErrInvalid)
	}
	if c.Proposal != nil {
		if c.Proposal.Receipt.SessionID != scope.SessionID || c.Proposal.Receipt.ProposalID == "" {
			return Scope{}, fmt.Errorf("%w: proposal receipt scope mismatch", ErrInvalid)
		}
		for _, eff := range c.Proposal.Effects {
			if eff.SessionID != scope.SessionID || eff.EffectID == "" {
				return Scope{}, fmt.Errorf("%w: proposal effect scope mismatch", ErrInvalid)
			}
		}
	}
	for _, mut := range c.Effects {
		if mut.EffectID == "" || mut.Apply == nil {
			return Scope{}, fmt.Errorf("%w: effect mutation requires effect_id and apply", ErrInvalid)
		}
	}
	return scope, nil
}
