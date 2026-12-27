package sim

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

func (s effectScenario) adapterID() string {
	if s == effectNodeReceipt {
		return effect.NodeAdapterID
	}
	return "sim-receiver"
}

// 审批已提交，派发者停顿到凭证过期。重试必须复用取消结果。
func (w *World) expireApprovedEffect(ctx context.Context, e *simEffect) error {
	svc, key := w.effectSim.svc, e.command.Key
	if err := svc.Decide(ctx, key.SessionID, key.EffectID, true, "end_user:"+e.budget.EndUser); err != nil {
		return err
	}
	st, err := svc.Load(ctx, key.SessionID)
	if err != nil {
		return err
	}
	if !st.EffectStates.Get(key.EffectID).Decision.GetApproved() {
		return errors.New("invariant: approval not committed")
	}
	w.effectSim.adapters[e.command.Audience] = e
	w.clock.Advance(3 * time.Second)
	for range 2 {
		if _, err := w.effectSim.core.DispatchPendingEffect(ctx, st, e.proposal.ExecId); err != nil {
			return err
		}
	}
	row, err := w.stores.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	after, err := svc.Load(ctx, key.SessionID)
	if err != nil {
		return err
	}
	if e.calls != 0 || row.DeliveryNo != 0 || row.CancelDisposition != effect.CancelledBeforeDispatch || row.OutcomeKnowledge != effect.FailedConfirmed || after.Seq != st.Seq+1 || after.EffectStates.Get(key.EffectID).Dispatched || after.EffectStates.Get(key.EffectID).CancelDisposition != v2.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH {
		return fmt.Errorf("invariant: expired approval %s deliveries=%d calls=%d", key.EffectID, row.DeliveryNo, e.calls)
	}
	if err := w.checkEffectBudget(ctx, e, key, usage.BudgetReleasedUnstarted, 0, 0); err != nil {
		return err
	}
	w.Stats.EffectsApprovalExpired++
	w.effectSim.active = nil
	return nil
}

// 接收方已执行但本地处理超时，断线后同一调用在卸载能力的设备上重放。
func (w *World) deliverUnknownNodeReceipt(ctx context.Context, e *simEffect, row effect.Effect) error {
	ledger := nodesdk.NewMemLedger()
	inv := &v2.Invoke{SessionId: row.SessionID, CallId: service.NodeEffectCallID(row.SessionID, row.EffectID), Capability: row.CapabilityID}
	device := nodesdk.NewExecutor(ledger, nodesdk.Capability{Spec: &v2.CapabilitySpec{Name: row.CapabilityID}, Handler: func(context.Context, string) ([]*v2.ContentBlock, error) {
		e.actions++
		return nil, context.DeadlineExceeded
	}})
	var first *v2.InvokeResult
	for _, executor := range []*nodesdk.Executor{device, nodesdk.NewExecutor(ledger)} {
		executor.Now = w.clock.Now
		res, err := executor.Execute(ctx, inv)
		if err != nil || e.actions != 1 || res.GetOutcomeKnowledge() != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN || first != nil && !proto.Equal(first, res) {
			return fmt.Errorf("invariant: node replay %s actions=%d err=%w", row.EffectID, e.actions, err)
		}
		first = res
		if err := w.effectSim.core.Hub.Result(ctx, e.budget.EndUser, row.Recipient, res); err != nil {
			return err
		}
	}
	held, err := w.stores.Effects.Get(ctx, row.Key)
	if err != nil || held.OutcomeKnowledge != effect.Unknown || held.DeliveryNo != 1 || !held.NextReconcileAt.IsZero() {
		return fmt.Errorf("invariant: unknown node effect %s: %w", row.EffectID, err)
	}
	if err := w.checkEffectBudget(ctx, e, row.Key, usage.BudgetUnknownHeld, 3, 0); err != nil {
		return err
	}
	w.Stats.EffectsNodeUnknown++
	return nil
}

type offlineSettlement struct{ usage.BudgetStore }

var errOfflineSettlement = errors.New("sim: budget owner unavailable")

func (offlineSettlement) Settle(context.Context, usage.BudgetReservationKey, int64, time.Time) (usage.BudgetReservation, error) {
	return usage.BudgetReservation{}, errOfflineSettlement
}

// Session 分片已接受迟到证据，预算分片第一次结算失败。先由后台补账，再验证应答重传幂等。
func (w *World) recoverNodeSettlement(ctx context.Context, e *simEffect) error {
	c, key := w.effectSim.core, e.command.Key
	res := &v2.InvokeResult{CallId: service.NodeEffectCallID(key.SessionID, key.EffectID), OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum()}
	send := func() error { return c.Hub.Result(ctx, e.budget.EndUser, e.command.Recipient, res) }
	original := c.Service.Budgets
	c.Service.Budgets = offlineSettlement{original}
	err := send()
	c.Service.Budgets = original
	if !errors.Is(err, errOfflineSettlement) {
		return fmt.Errorf("invariant: settlement fault missed: %w", err)
	}
	if err := w.checkEffectBudget(ctx, e, key, usage.BudgetUnknownHeld, 3, 0); err != nil {
		return err
	}
	row, err := w.stores.Effects.Get(ctx, key)
	if err != nil || row.OutcomeKnowledge != effect.Succeeded {
		return fmt.Errorf("invariant: missing durable late success: %w", err)
	}
	if err := c.Service.ReconcileBudgets(ctx, 16); err != nil {
		return err
	}
	if err := w.checkEffectBudget(ctx, e, key, usage.BudgetSettled, 0, 3); err != nil {
		return err
	}
	for range 2 {
		if err := send(); err != nil {
			return err
		}
	}
	artifacts, err := c.Artifacts.List(ctx, key.SessionID)
	if err != nil || len(artifacts) != 2 {
		return fmt.Errorf("invariant: node receipt artifacts=%d err=%w", len(artifacts), err)
	}
	events, err := w.log.Read(ctx, key.SessionID, e.accepted.AcceptedSeq, 0)
	if err != nil {
		return err
	}
	for _, event := range events {
		if ev := event.GetEffectEvidenceRecorded(); ev != nil {
			if event.GetEnvelope().GetProvenance() != v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED {
				return errors.New("invariant: node evidence lost external provenance")
			}
			receipt := &effect.Evidence{
				Key: key, AdapterID: row.AdapterID, Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256,
				DispatchEpoch: row.DispatchEpoch, ReceiverReceiptID: ev.ReceiverReceiptId,
				EvidenceRef: ev.EvidenceRef, EvidenceSHA256: ev.EvidenceSha256, EvidenceMediaType: ev.EvidenceMediaType,
				Untrusted: true,
			}
			switch ev.OutcomeKnowledge {
			case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
				receipt.Outcome = effect.Unknown
				e.unknown = receipt
			case v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:
				receipt.Outcome = effect.Succeeded
				e.success = receipt
			}
		}
	}
	if e.success == nil || e.unknown == nil {
		return errors.New("invariant: missing node receipt events")
	}
	if err := w.finishEffect(ctx, e); err != nil {
		return err
	}
	w.Stats.EffectsNodeReplay++
	w.Stats.EffectsBudgetRecovered++
	return nil
}

type offlineRelease struct{ usage.BudgetStore }

func (offlineRelease) ReleaseUnstarted(context.Context, usage.BudgetReservationKey, time.Time) (usage.BudgetReservation, error) {
	return usage.BudgetReservation{}, errOfflineSettlement
}

type lostReservationReply struct {
	usage.BudgetStore
	key effect.Key
}

func (b *lostReservationReply) ReserveBatch(ctx context.Context, reqs []usage.BudgetReserveRequest) ([]usage.BudgetReservation, error) {
	rows, err := b.BudgetStore.ReserveBatch(ctx, reqs)
	if err != nil {
		return nil, err
	}
	b.key = effect.Key{SessionID: rows[0].SessionID, EffectID: rows[0].EffectID}
	return nil, errOfflineSettlement
}

// 预算提交后、Session 事务前丢回包。接管后重新构建请求，强制走新摘要的预留。
func (w *World) loseReservationReply(ctx context.Context, e *simEffect, st *session.State) (effect.Key, error) {
	svc := w.effectSim.svc
	lost := &lostReservationReply{BudgetStore: svc.Budgets}
	svc.Budgets = lost
	_, err := svc.SubmitProposal(ctx, st.SessionID, e.proposal, nil)
	svc.Budgets = lost.BudgetStore
	if !errors.Is(err, errOfflineSettlement) {
		return effect.Key{}, fmt.Errorf("invariant: reserve fault missed: %w", err)
	}
	if err := w.checkEffectBudget(ctx, e, lost.key, usage.BudgetReserved, 3, 0); err != nil {
		return effect.Key{}, err
	}
	if _, err := svc.Effects.Get(ctx, lost.key); !errors.Is(err, effect.ErrNotFound) {
		return effect.Key{}, fmt.Errorf("invariant: unexpected effect before takeover: %w", err)
	}
	if err := svc.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: e.proposal.ExecId, BizVersion: "v1", ExecEpoch: 2}}}); err != nil {
		return effect.Key{}, err
	}
	req, err := svc.BuildDecideRequest(ctx, st, e.proposal.ExecId)
	if err != nil {
		return effect.Key{}, err
	}
	e.proposal.ExecEpoch, e.proposal.ConsumedSeq = req.ExecEpoch, req.FactsThrough
	return lost.key, nil
}
