package service

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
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
		return s.applyBudgetOutcome(ctx, &row, &r)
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

// 每次事务重算都重新捕获，避免用已回滚的效果跨分片结算。
type effectSettlement struct {
	key usage.BudgetKey
	row effect.Effect
}

func (b *effectSettlement) capture(st *session.State, row effect.Effect) error {
	if !isBudgetedEffect(row.EffectID) {
		return nil
	}
	exec := st.Executions[row.ExecID]
	if exec == nil {
		return ErrExecutionConfiguration
	}
	b.key, b.row = executionBudgetKey(st, exec), row
	return nil
}

// 输出和取消只在事务成功后结算，丢回包时由重放或后台核对补齐。
func (s *Service) settleCommitted(ctx context.Context, b *effectSettlement, writeErr error) error {
	if writeErr != nil || !b.key.Valid() {
		return writeErr
	}
	return s.reconcileEffectBudget(context.WithoutCancel(ctx), b.key, &b.row)
}

// 交互响应没有外部回执，只结算已确认的成功。普通回执还可报告未知，暂留额度。
func (s *Service) settleEvidence(ctx context.Context, b *effectSettlement, ev *effect.Evidence, writeErr error) error {
	if !b.key.Valid() || errors.Is(writeErr, session.ErrGone) {
		return writeErr
	}
	post := context.WithoutCancel(ctx)
	if writeErr != nil {
		// 事务回包可能丢失，回读后只采信持久结果。
		row, err := s.Effects.Get(post, b.row.Key)
		if err != nil {
			return errors.Join(writeErr, err)
		}
		b.row = row
	} else if ev != nil && ev.Outcome == effect.Unknown && b.row.OutcomeKnowledge == effect.Pending {
		b.row.OutcomeKnowledge = effect.Unknown
	}
	if ev == nil && b.row.OutcomeKnowledge != effect.Succeeded {
		return writeErr
	}
	err := s.reconcileEffectBudget(post, b.key, &b.row)
	if writeErr != nil || ev == nil {
		return errors.Join(writeErr, err)
	}
	return err
}

func (s *Service) reconcileEffectBudget(ctx context.Context, k usage.BudgetKey, row *effect.Effect) error {
	if row.OutcomeKnowledge == effect.Pending {
		return nil
	}
	rows, err := s.effectBudgetRows(ctx, k, row.Key)
	if err != nil {
		return err
	}
	for i := range rows {
		err = errors.Join(err, s.applyBudgetOutcome(ctx, row, &rows[i]))
	}
	return err
}

func (s *Service) applyBudgetOutcome(ctx context.Context, row *effect.Effect, r *usage.BudgetReservation) error {
	outcome := row.OutcomeKnowledge
	if row.CancelDisposition == effect.CancelledBeforeDispatch && outcome == effect.FailedConfirmed && row.DeliveryNo == 0 && row.DispatchStage != effect.DispatchStarted {
		_, err := s.Budgets.ReleaseUnstarted(ctx, r.BudgetReservationKey, s.Store.Clock.Now())
		return err
	}
	switch outcome {
	case effect.Succeeded, effect.FailedConfirmed:
		if row.DispatchStage != effect.DispatchStarted || row.CancelDisposition == effect.CancelledBeforeDispatch {
			return usage.ErrBudgetConflict
		}
		amount := int64(0)
		// 调用次数按派发计费，业务失败也已占用接收方。其他维度保留原结算规则。
		if outcome == effect.Succeeded || r.Dimension == "calls" {
			amount = r.ReservedAmount
		}
		_, err := s.Budgets.Settle(ctx, r.BudgetReservationKey, amount, s.Store.Clock.Now())
		return err
	case effect.Unknown, effect.ConflictedReview:
		current, markErr := s.Budgets.MarkUnknown(ctx, r.BudgetReservationKey, s.Store.Clock.Now())
		// 迟到的未知通知可能和真实回执的结清并行。
		if !errors.Is(markErr, usage.ErrBudgetTransition) || current.State != usage.BudgetSettled {
			return markErr
		}
	}
	return nil
}
