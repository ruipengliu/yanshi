package wiring

import (
	"context"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type routedUsage struct{ r *storeRouter }

var _ usage.Store = routedUsage{}

func (x routedUsage) Record(ctx context.Context, e *usage.Entry) error {
	return routeErr(ctx, x.r, shard.EndUser, e.EndUser, func(ctx context.Context, s *Stores) error {
		return s.Usage.Record(ctx, e)
	})
}

func (x routedUsage) DeleteEndUser(ctx context.Context, businessLine, endUser string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Usage.DeleteEndUser(ctx, businessLine, endUser)
	})
}

func (x routedUsage) AnonymizeEntry(ctx context.Context, endUser, id string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Usage.AnonymizeEntry(ctx, endUser, id)
	})
}

type routedTiers struct{ r *storeRouter }

var _ usage.TierStore = routedTiers{}

func (x routedTiers) Get(ctx context.Context, businessLine, endUser string) (string, error) {
	return routeValue(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) (string, error) {
		return s.Tiers.Get(ctx, businessLine, endUser)
	})
}

func (x routedTiers) Put(ctx context.Context, businessLine, endUser, tier string, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Tiers.Put(ctx, businessLine, endUser, tier, at)
	})
}

func (x routedTiers) Delete(ctx context.Context, businessLine, endUser string) error {
	return routeErr(ctx, x.r, shard.EndUser, endUser, func(ctx context.Context, s *Stores) error {
		return s.Tiers.Delete(ctx, businessLine, endUser)
	})
}

type routedBudgets struct{ r *storeRouter }

func (x routedBudgets) InitBudget(ctx context.Context, bl, eu, root, sid string, limits map[string]int64, at time.Time) error {
	return routeErr(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) error {
		return usage.UnprotectBudgets(s.Budgets).InitBudget(ctx, bl, eu, root, sid, limits, at)
	})
}

func (x routedBudgets) GetBudget(ctx context.Context, bl, eu, root string) (usage.ExecutionBudget, error) {
	return routeValue(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) (usage.ExecutionBudget, error) {
		return usage.UnprotectBudgets(s.Budgets).GetBudget(ctx, bl, eu, root)
	})
}

func (x routedBudgets) Reserve(ctx context.Context, req usage.BudgetReserveRequest) (usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, req.EndUser, func(ctx context.Context, s *Stores) (usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).Reserve(ctx, req)
	})
}

func (x routedBudgets) ReserveBatch(ctx context.Context, reqs []usage.BudgetReserveRequest) ([]usage.BudgetReservation, error) {
	if len(reqs) == 0 {
		return nil, usage.ErrBudgetConflict
	}
	return routeValue(ctx, x.r, shard.EndUser, reqs[0].EndUser, func(ctx context.Context, s *Stores) ([]usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).ReserveBatch(ctx, reqs)
	})
}

func (x routedBudgets) GetReservation(ctx context.Context, k usage.BudgetReservationKey) (usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) (usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).GetReservation(ctx, k)
	})
}

func (x routedBudgets) ListReservations(ctx context.Context, k usage.BudgetKey, effectID string) ([]usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) ([]usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).ListReservations(ctx, k, effectID)
	})
}

func (x routedBudgets) OpenReservations(ctx context.Context, k usage.BudgetKey) ([]usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) ([]usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).OpenReservations(ctx, k)
	})
}

func (x routedBudgets) Settle(ctx context.Context, k usage.BudgetReservationKey, amount int64, at time.Time) (usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) (usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).Settle(ctx, k, amount, at)
	})
}

func (x routedBudgets) ReleaseUnstarted(ctx context.Context, k usage.BudgetReservationKey, at time.Time) (usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) (usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).ReleaseUnstarted(ctx, k, at)
	})
}

func (x routedBudgets) MarkUnknown(ctx context.Context, k usage.BudgetReservationKey, at time.Time) (usage.BudgetReservation, error) {
	return routeValue(ctx, x.r, shard.EndUser, k.EndUser, func(ctx context.Context, s *Stores) (usage.BudgetReservation, error) {
		return usage.UnprotectBudgets(s.Budgets).MarkUnknown(ctx, k, at)
	})
}

func (x routedBudgets) DeleteSessionForEndUser(ctx context.Context, eu, sid string) error {
	return routeErr(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) error {
		return usage.UnprotectBudgets(s.Budgets).DeleteSessionForEndUser(ctx, eu, sid)
	})
}

func (x routedBudgets) DeleteEndUser(ctx context.Context, bl, eu string) error {
	return routeErr(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) error {
		return usage.UnprotectBudgets(s.Budgets).DeleteEndUser(ctx, bl, eu)
	})
}

func (x routedBudgets) HasEndUser(ctx context.Context, bl, eu string) (bool, error) {
	return routeValue(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) (bool, error) {
		return usage.UnprotectBudgets(s.Budgets).HasEndUser(ctx, bl, eu)
	})
}

func (x routedBudgets) HasSessionForEndUser(ctx context.Context, eu, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.EndUser, eu, func(ctx context.Context, s *Stores) (bool, error) {
		return usage.UnprotectBudgets(s.Budgets).HasSessionForEndUser(ctx, eu, sid)
	})
}
