package service

import (
	"context"
	"errors"

	"yanshi/internal/effect"
	"yanshi/internal/session"
	"yanshi/internal/usage"
)

// ReconcileBudgets 由对账器独立驱动。即使 Run 已终结、回执不再重发也能补账。
func (s *Service) ReconcileBudgets(ctx context.Context, limit int) error {
	if s.Budgets == nil {
		return nil
	}
	if s.Store == nil || s.Store.Clock == nil || s.Effects == nil {
		return ErrExecutionConfiguration
	}
	rows, err := s.Budgets.ClaimBudgetChecks(ctx, s.Store.Clock.Now(), limit)
	return errors.Join(err, s.repairReservations(ctx, rows))
}

func (s *Service) repairReservations(ctx context.Context, rows []usage.BudgetReservation) error {
	var errs []error
	for _, r := range rows {
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), errors.Join(errs...))
		}
		if !isBudgetedEffect(r.EffectID) {
			continue
		}
		if err := s.repairReservation(ctx, r); err != nil && !errors.Is(err, session.ErrGone) && !errors.Is(err, ErrNotFound) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (s *Service) repairReservation(ctx context.Context, r usage.BudgetReservation) error {
	key := effect.Key{SessionID: r.SessionID, EffectID: r.EffectID}
	row, readErr := s.Effects.Get(ctx, key)
	o := r.Origin
	if readErr != nil {
		if !errors.Is(readErr, effect.ErrNotFound) {
			return readErr
		}
		if r.State != usage.BudgetReserved || o.ExecID == "" || o.ReceiptID == "" || o.Digest == "" || o.ExecEpoch == 0 {
			return nil
		}
	} else if row.OutcomeKnowledge == effect.Pending || r.State == usage.BudgetUnknownHeld && (row.OutcomeKnowledge == effect.Unknown || row.OutcomeKnowledge == effect.ConflictedReview) {
		// 大部分轮询无需改变余额，也无需装载会话历史。
		return nil
	}
	st, err := s.Load(ctx, r.SessionID)
	if err != nil {
		return err
	}
	if readErr == nil {
		exec := st.Executions[row.ExecID]
		if exec == nil || executionBudgetKey(st, exec) != r.BudgetKey || o.ExecID != "" && o.ExecID != row.ExecID {
			return usage.ErrBudgetConflict
		}
		// 不重发、不取消。只采纳效果账本已有的确证或未知结论。
		return s.applyBudgetOutcome(ctx, row, row.OutcomeKnowledge, r)
	}
	exec := st.Executions[o.ExecID]
	if exec == nil || executionBudgetKey(st, exec) != r.BudgetKey {
		return usage.ErrBudgetConflict
	}
	if _, ok := st.EffectStates[r.EffectID]; ok || st.DispatchedEffects[r.EffectID] {
		return nil
	}
	fenceID, err := executionID("prop", r.SessionID, "budget_rejected", o.ReceiptID, o.Digest)
	if err != nil {
		return err
	}
	// 缺行和超时都不能证明没有在途提交。只有代次或版本已越过、终态，
	// 或拒绝围栏已持久化，才可在同一 Session 提交锁下复核回执并封住旧提案。
	if st.Closed == nil && exec.Active && exec.ExecEpoch <= o.ExecEpoch && exec.StateRev <= o.StateRev {
		fence, err := lookupProposal(ctx, s.ProposalReceipts, r.SessionID, fenceID, o.Digest)
		if err != nil || fence == nil {
			return err
		}
	}
	return s.releaseRejectedBudget(ctx, r.SessionID, o.ReceiptID, fenceID, o.Digest, nil, []usage.BudgetReserveRequest{{BudgetReservationKey: r.BudgetReservationKey}})
}
