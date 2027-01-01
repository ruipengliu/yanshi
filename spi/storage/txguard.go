package storage

import (
	"context"
	"fmt"
	"sync/atomic"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

type sessionTxCtxKey struct{}

// EnterSessionTxContext binds ctx to an active single-session transaction and
// fails closed if a nested Transact call is attempted on the same context.
func EnterSessionTxContext(ctx context.Context, sessionID string) (context.Context, error) {
	if sessionID == "" {
		return nil, fmt.Errorf("%w: empty session_id", ErrInvalid)
	}
	if ctx.Value(sessionTxCtxKey{}) != nil {
		return nil, fmt.Errorf("%w: nested session transaction", ErrInvalid)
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

func (g guardedSessionView) Blocked(ctx context.Context) (bool, error) {
	if err := g.checkOpen(); err != nil {
		return false, err
	}
	return g.view.Blocked(ctx)
}

func (g guardedSessionView) CoversDeletions(r TombstoneReader) bool {
	if g.checkOpen() != nil {
		return false
	}
	return g.view.CoversDeletions(r)
}

// ResolveCommitScope validates and resolves the effective owner scope for a
// SessionCommit against the transaction's initial scope.
func ResolveCommitScope(txScope, commitScope Scope) (Scope, error) {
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
// declarative SessionCommit before any backend write is issued.
func ValidateSessionCommit(scope Scope, c SessionCommit) error {
	scope, err := ResolveCommitScope(scope, c.Scope)
	if err != nil {
		return err
	}
	if c.Wake != nil {
		if len(c.Events) == 0 {
			return fmt.Errorf("%w: wake requires events", ErrInvalid)
		}
		if err := c.Wake.Validate(); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalid, err)
		}
	}
	if len(c.Outbox) > 0 && len(c.Events) == 0 {
		return fmt.Errorf("%w: outbox envelopes require events", ErrInvalid)
	}
	if c.Proposal != nil {
		if c.Proposal.Receipt.SessionID != scope.SessionID || c.Proposal.Receipt.ProposalID == "" {
			return fmt.Errorf("%w: proposal receipt scope mismatch", ErrInvalid)
		}
		for _, eff := range c.Proposal.Effects {
			if eff.SessionID != scope.SessionID || eff.EffectID == "" {
				return fmt.Errorf("%w: proposal effect scope mismatch", ErrInvalid)
			}
		}
	}
	for _, mut := range c.Effects {
		if mut.EffectID == "" {
			return fmt.Errorf("%w: effect mutation missing effect_id", ErrInvalid)
		}
		if (mut.FastCAS == nil) == (mut.Apply == nil) {
			return fmt.Errorf("%w: effect mutation requires exactly one of FastCAS or Apply", ErrInvalid)
		}
		if mut.FastCAS != nil && (mut.FastCAS.Expected.SessionID != scope.SessionID || mut.FastCAS.Expected.EffectID != mut.EffectID ||
			mut.FastCAS.Updated.SessionID != scope.SessionID || mut.FastCAS.Updated.EffectID != mut.EffectID || mut.FastCAS.ReceiptID == "") {
			return fmt.Errorf("%w: fast CAS scope mismatch", ErrInvalid)
		}
	}
	return nil
}
