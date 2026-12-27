package service

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

const budgetEffectPrefix = "effb"

func executionBudgetKey(st *session.State, exec *session.Execution) usage.BudgetKey {
	return usage.BudgetKey{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(), RootExecID: exec.RootExecID}
}

func isBudgetedEffect(id string) bool { return strings.HasPrefix(id, budgetEffectPrefix+"_v1_") }

// ensureCallBudget 只按已提交的启动事件建账。子执行和已有受管效果的根执行不得重建丢失的账本。
func (s *Service) ensureCallBudget(ctx context.Context, st *session.State, exec *session.Execution) error {
	if exec.CallBudget == nil || exec.CallBudget.Limit == nil {
		return nil
	}
	if s.Budgets == nil || s.Store.Clock == nil {
		return ErrExecutionConfiguration
	}
	k := executionBudgetKey(st, exec)
	b, err := s.Budgets.GetBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID)
	if errors.Is(err, usage.ErrBudgetNotFound) && exec.ExecID == exec.RootExecID && exec.StateRev == 0 {
		return s.Budgets.InitBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID, st.SessionID, map[string]int64{"calls": exec.CallBudget.GetLimit()}, s.Store.Clock.Now())
	}
	if err != nil {
		return err
	}
	if err := checkCallBudget(st, exec, b); err != nil || b.Reserved["calls"] == 0 {
		return err
	}
	// 接收方已交付证据后可能没有第二次回调。消费新事实前补做跨分片结算，
	// 据持久化回执补账，避免重新派发或再次写入工件。
	for _, id := range exec.EffectIDs {
		if !isBudgetedEffect(id) || st.EffectStates.Get(id).OutcomeSeq <= exec.ConsumedSeq {
			continue
		}
		row, err := s.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: id})
		if err != nil {
			return err
		}
		if row.ExecID != exec.ExecID {
			return usage.ErrBudgetConflict
		}
		if err := s.replayEffectBudget(ctx, st, row); err != nil {
			return err
		}
	}
	return nil
}

func checkCallBudget(st *session.State, exec *session.Execution, b usage.ExecutionBudget) error {
	if exec.CallBudget != nil && exec.CallBudget.Limit != nil {
		if n, ok := b.Limits["calls"]; !ok || n != exec.CallBudget.GetLimit() || exec.ExecID == exec.RootExecID && b.RootSessionID != st.SessionID {
			return usage.ErrBudgetConflict
		}
	}
	return nil
}

// 新执行只按首个启动事件计费。旧 Worker 用 Run ID 作执行 ID，仅能力提案需查
// 已有树账本；独立创建的旧执行仍由适配器显式提供 BudgetCharges。
func (s *Service) chargeManagedCalls(ctx context.Context, st *session.State, exec *session.Execution, intents []*v2.EffectIntent) (bool, error) {
	if !slices.ContainsFunc(intents, func(in *v2.EffectIntent) bool { return in.GetKind() == v2.EffectKind_EFFECT_KIND_CAPABILITY }) {
		return false, nil
	}
	if exec.CallBudget == nil || exec.CallBudget.Limit == nil {
		return false, nil
	}
	if s.Budgets == nil {
		return false, ErrExecutionConfiguration
	}
	return true, nil
}

func (s *Service) reserveProposalBudget(ctx context.Context, knownSt *session.State, sid string, p *v2.Proposal, receiptID, digest string, preflight *proposalDisclosure) ([]usage.BudgetReserveRequest, bool, error) {
	if s.Budgets == nil || len(p.GetIntents()) == 0 {
		return nil, true, nil
	}
	if s.Store == nil || s.Store.Clock == nil {
		return nil, false, ErrExecutionConfiguration
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return nil, false, err
	}
	st := knownSt
	if st == nil || st.SessionID != sid || st.Created == nil || st.Seq == 0 {
		var err error
		st, err = s.Load(ctx, sid)
		if err != nil {
			return nil, false, err
		}
	}
	exec, err := s.proposalExecution(st, p)
	if err != nil {
		return nil, false, err
	}
	_, _, requests, err := s.planEffects(ctx, st, exec, p, digest, preflight)
	if err != nil || len(requests) == 0 {
		return nil, err == nil, err
	}
	k := requests[0].BudgetKey
	b, err := s.Budgets.GetBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID)
	if errors.Is(err, usage.ErrBudgetNotFound) {
		return nil, false, errors.Join(usage.ErrBudgetExceeded, err)
	}
	if err != nil {
		return nil, false, err
	}
	if err := checkCallBudget(st, exec, b); err != nil {
		return nil, false, err
	}
	if err := s.checkExecutionDeletion(ctx, b.RootSessionID); err != nil {
		return nil, false, err
	}
	for i := range requests {
		requests[i].Origin = usage.BudgetOrigin{ExecID: exec.ExecID, ExecEpoch: exec.ExecEpoch, StateRev: exec.StateRev, ReceiptID: receiptID, Digest: digest}
	}
	rows, err := s.Budgets.ReserveBatch(ctx, requests)
	if errors.Is(err, usage.ErrBudgetExceeded) {
		// 接管不能等后台轮询。只在额度不足时核对此树，绝不持预算锁跨分片调用。
		open, readErr := s.Budgets.OpenReservations(ctx, k)
		if readErr != nil {
			return nil, false, readErr
		}
		if len(open) == 0 && len(b.Reserved) == 0 {
			return nil, false, err
		}
		repairErr := s.repairReservations(ctx, open)
		rows, err = s.Budgets.ReserveBatch(ctx, requests)
		if errors.Is(err, usage.ErrBudgetExceeded) && repairErr != nil {
			return nil, false, repairErr
		}
	}
	if errors.Is(err, usage.ErrBudgetNotFound) {
		return nil, false, errors.Join(usage.ErrBudgetExceeded, err)
	}
	if err != nil {
		return nil, false, err
	}
	// 并行提交可能已完成。仍进事务查正式回执，但已释放的预留不能支持新的接受。
	funded := !slices.ContainsFunc(rows, func(r usage.BudgetReservation) bool { return r.State != usage.BudgetReserved })
	return requests, funded, nil
}

func (s *Service) releaseRejectedBudget(ctx context.Context, sid, receiptID, fenceID, digest string,
	result *v2.SubmitProposalResponse, requests []usage.BudgetReserveRequest) error {
	if result.GetStatus() != v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
		// 先用同一 Session 提交锁确认接受回执。永久拒绝时写下屏障，
		// 使已在途的同提案重试不能在退款之后接受。
		err := s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
			accepted, err := lookupProposal(ctx, stores.Proposals, sid, receiptID, digest)
			if err != nil && !errors.Is(err, ErrProposalConflict) {
				return session.Decision{}, err
			}
			result = accepted
			if accepted != nil || errors.Is(err, ErrProposalConflict) {
				return session.Decision{}, nil
			}
			if fence, readErr := lookupProposal(ctx, stores.Proposals, sid, fenceID, digest); readErr != nil || fence != nil {
				return session.Decision{}, readErr
			}
			if st.Seq > math.MaxInt64 {
				return session.Decision{}, effect.ErrInvalid
			}
			_, err = stores.Proposals.PutProposalReceipt(ctx, effect.ProposalReceipt{
				SessionID: sid, ProposalID: fenceID, ProposalDigest: digest, AcceptedSeq: int64(st.Seq),
				ResultJSON: []byte(`{"status":"SUBMIT_PROPOSAL_STATUS_REJECTED","rejectionCode":"budget_admission_rejected"}`),
			})
			return session.Decision{}, err
		})
		if err != nil {
			return err
		}
	}
	accepted := make(map[string]bool)
	for _, id := range result.GetEffectIdsByIntent() {
		accepted[id] = true
	}
	var err error
	for _, req := range requests {
		if !accepted[req.EffectID] {
			_, releaseErr := s.Budgets.ReleaseUnstarted(ctx, req.BudgetReservationKey, s.Store.Clock.Now())
			err = errors.Join(err, releaseErr)
		}
	}
	return err
}

func (s *Service) checkEffectBudgetForDispatch(ctx context.Context, key effect.Key) (string, error) {
	if s.Budgets == nil || s.Effects == nil {
		return "", ErrExecutionConfiguration
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return "", err
	}
	st, err := s.Load(ctx, key.SessionID)
	if err != nil {
		return "", err
	}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return "", err
	}
	return s.checkEffectBudgetForDispatchWith(ctx, st, row)
}

func (s *Service) checkEffectBudgetForDispatchWith(ctx context.Context, st *session.State, row effect.Effect) (string, error) {
	if s.Budgets == nil || s.Effects == nil {
		return "", ErrExecutionConfiguration
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return "", err
	}
	key := row.Key
	exec := st.Executions.Get(row.ExecID)
	if exec == nil {
		return "", ErrConflict
	}
	k := executionBudgetKey(st, exec)
	b, err := s.Budgets.GetBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID)
	if err != nil {
		return "", err
	}
	if err := checkCallBudget(st, exec, b); err != nil {
		return "", err
	}
	if err := s.checkExecutionDeletion(ctx, b.RootSessionID); err != nil {
		return "", err
	}
	rows, err := s.effectBudgetRows(ctx, k, key)
	if err != nil {
		return "", err
	}
	for _, r := range rows {
		if r.State != usage.BudgetReserved {
			return "", usage.ErrBudgetTransition
		}
	}
	deleted, err := lifecycle.EndUserDeleted(ctx, s.Deletions, k.BusinessLine, k.EndUser)
	if deleted {
		return "", session.ErrGone
	}
	return b.RootSessionID, err
}

func (s *Service) effectBudgetRows(ctx context.Context, k usage.BudgetKey, key effect.Key) ([]usage.BudgetReservation, error) {
	if s.Budgets == nil || !k.Valid() {
		return nil, ErrExecutionConfiguration
	}
	rows, err := s.Budgets.ListReservations(ctx, k, key.EffectID)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, usage.ErrBudgetNotFound
	}
	for _, row := range rows {
		if row.SessionID != key.SessionID {
			return nil, usage.ErrBudgetConflict
		}
	}
	return rows, nil
}

// HoldUnknownEffectBudget 补记对账器直接写下的未知结论。会话关闭后也要保留占用。
func (s *Service) HoldUnknownEffectBudget(ctx context.Context, key effect.Key) error {
	if !isBudgetedEffect(key.EffectID) {
		return nil
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return err
	}
	post := context.WithoutCancel(ctx)
	st, err := s.Load(post, key.SessionID)
	if err != nil {
		return err
	}
	row, err := s.Effects.Get(post, key)
	if err != nil || row.OutcomeKnowledge != effect.Unknown {
		return err
	}
	return s.replayEffectBudget(post, st, row)
}

func (s *Service) replayEffectBudget(ctx context.Context, st *session.State, row effect.Effect) error {
	exec := st.Executions.Get(row.ExecID)
	if exec == nil {
		return ErrExecutionConfiguration
	}
	return s.reconcileEffectBudget(ctx, executionBudgetKey(st, exec), &row)
}
