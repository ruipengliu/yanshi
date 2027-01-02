package sim

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	nodesdk "github.com/ruipengliu/yanshi/sdk/go/node"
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
	if err := svc.Decide(ctx, key.SessionID, key.EffectID, true, "end_user:"+e.endUser); err != nil {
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
		if _, _, err := w.effectSim.core.DispatchPendingEffect(ctx, st, e.proposal.ExecId); err != nil {
			return err
		}
	}
	row, err := w.effectSim.core.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	after, err := svc.Load(ctx, key.SessionID)
	if err != nil {
		return err
	}
	if e.calls != 0 || row.DeliveryNo != 0 || row.CancelDisposition != effect.CancelledBeforeDispatch || row.OutcomeKnowledge != effect.FailedConfirmed || after.Seq != st.Seq+1 || after.EffectStates.Get(key.EffectID).Dispatched || after.EffectStates.Get(key.EffectID).CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH {
		return fmt.Errorf("invariant: expired approval %s deliveries=%d calls=%d", key.EffectID, row.DeliveryNo, e.calls)
	}
	w.Stats.EffectsApprovalExpired++
	w.effectSim.active = nil
	return nil
}

// 接收方已执行但本地处理超时，断线后同一调用在卸载能力的设备上重放。
func (w *World) deliverUnknownNodeReceipt(ctx context.Context, e *simEffect, row effect.Effect) error {
	ledger := nodesdk.NewMemLedger()
	inv := &v1.DispatchInvoke{SessionId: row.SessionID, CallId: service.NodeEffectCallID(row.SessionID, row.EffectID), Capability: row.CapabilityID}
	device := nodesdk.NewExecutor(ledger, nodesdk.Capability{Spec: &v1.CapabilitySpec{Name: row.CapabilityID}, Handler: func(context.Context, string) ([]*v1.ContentBlock, error) {
		e.actions++
		return nil, context.DeadlineExceeded
	}})
	var first *v1.InvokeResult
	for _, executor := range []*nodesdk.Executor{device, nodesdk.NewExecutor(ledger)} {
		executor.Now = w.clock.Now
		res, err := executor.Execute(ctx, inv)
		if err != nil || e.actions != 1 || res.GetOutcomeKnowledge() != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN || first != nil && !proto.Equal(first, res) {
			return fmt.Errorf("invariant: node replay %s actions=%d err=%w", row.EffectID, e.actions, err)
		}
		first = res
		if err := w.effectSim.core.Hub.Result(ctx, e.endUser, row.Recipient, res); err != nil {
			return err
		}
	}
	held, err := w.effectSim.core.Effects.Get(ctx, row.Key)
	if err != nil || held.OutcomeKnowledge != effect.Unknown || held.DeliveryNo != 1 || !held.NextReconcileAt.IsZero() {
		return fmt.Errorf("invariant: unknown node effect %s: %w", row.EffectID, err)
	}
	w.Stats.EffectsNodeUnknown++
	return nil
}

// 迟到的节点成功回执落地后，重传同一应答必须保持幂等。
func (w *World) recoverNodeSettlement(ctx context.Context, e *simEffect) error {
	c, key := w.effectSim.core, e.command.Key
	res := &v1.InvokeResult{CallId: service.NodeEffectCallID(key.SessionID, key.EffectID), OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED.Enum()}
	send := func() error { return c.Hub.Result(ctx, e.endUser, e.command.Recipient, res) }
	for range 2 {
		if err := send(); err != nil {
			return err
		}
	}
	row, err := w.effectSim.core.Effects.Get(ctx, key)
	if err != nil || row.OutcomeKnowledge != effect.Succeeded {
		return fmt.Errorf("invariant: missing durable late success: %w", err)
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
			if event.GetEnvelope().GetProvenance() != v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED {
				return errors.New("invariant: node evidence lost external provenance")
			}
			receipt := &effect.Evidence{
				Key: key, AdapterID: row.AdapterID, Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256,
				DispatchEpoch: row.DispatchEpoch, ReceiverReceiptID: ev.ReceiverReceiptId,
				EvidenceRef: ev.EvidenceRef, EvidenceSHA256: ev.EvidenceSha256, EvidenceMediaType: ev.EvidenceMediaType,
				Untrusted: true,
			}
			switch ev.OutcomeKnowledge {
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN:
				receipt.Outcome = effect.Unknown
				e.unknown = receipt
			case v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED:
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
	return nil
}
