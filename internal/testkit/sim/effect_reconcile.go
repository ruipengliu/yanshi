package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
)

func (w *World) stepEffects(quiescing bool) error {
	ctx := context.Background()
	e := w.effectSim.active
	if e == nil {
		remaining := w.effectSim.remaining
		if len(remaining) == 0 || (!quiescing && w.effectRNG.IntN(5) != 0) {
			return nil
		}
		e = &simEffect{scenario: remaining[0]}
		w.effectSim.active, w.effectSim.remaining = e, remaining[1:]
		return w.startEffect(ctx, e)
	}
	key := e.command.Key
	if e.deleteRequested {
		tomb, err := w.deletions.Get(ctx, key.SessionID)
		if err != nil {
			return err
		}
		if tomb.CompletedAt.IsZero() {
			return nil
		}
		late := *e.success
		late.ReceiverReceiptID = "after-delete"
		err = w.effectSim.svc.RecordEffectEvidence(ctx, late)
		if !errors.Is(err, session.ErrGone) && !errors.Is(err, effect.ErrDeleted) {
			return fmt.Errorf("invariant: late evidence for deleted effect %s: %w", key.EffectID, err)
		}
		for _, part := range w.stores.Shards() {
			if err := checkDeletedEffects(ctx, part, key.SessionID, e.budget.EndUser); err != nil {
				return err
			}
		}
		w.Stats.EffectLateRejectedOnTombstone++
		w.effectSim.active = nil
		return nil
	}
	if w.clock.Now().Before(e.reconcileAt) {
		return nil
	}
	if e.awaitingLate && e.scenario == effectNodeReceipt {
		return w.recoverNodeSettlement(ctx, e)
	}
	if e.awaitingLate {
		if err := w.effectSim.svc.RecordEffectEvidence(ctx, *e.success); err != nil {
			return err
		}
		return w.finishEffect(ctx, e)
	}
	if e.abandonedClaim == 0 && (e.scenario == effectKeyedRetry || e.scenario == effectQueryableRetry || e.scenario == effectPolled) {
		claims, err := w.stores.Effects.ClaimDueReconciles(ctx, time.Duration(2+w.effectRNG.IntN(5))*time.Second, 1)
		if err != nil {
			return err
		}
		if len(claims) != 1 || claims[0].Key != key {
			return fmt.Errorf("invariant: first reconcile claim did not find effect %s", key.EffectID)
		}
		e.abandonedClaim, e.reconcileAt = claims[0].ReconcileClaim, claims[0].ReconcileLeaseUntil
		w.Stats.EffectsWorkerCrashes++
		return nil
	}
	return w.reconcileEffect(ctx, e)
}

func (w *World) reconcileEffect(ctx context.Context, e *simEffect) error {
	svc := w.effectSim.svc
	var publishErr error
	reconciler := effect.Reconciler{
		Clock: w.clock, Effects: svc.Effects, Adapter: e,
		SessionStatus: svc.EffectSessionStatus, Tracer: svc.Tracer,
		AuthorizeDispatch: func(ctx context.Context, _ effect.Effect) (effect.VerifiedApproval, error) {
			return svc.EffectApproval.VerifyDispatch(ctx, svc.KernelKeys, e.proof.Token, e.command)
		},
		RecordEvidence: svc.RecordEffectEvidence,
		OnOutcome: func(ctx context.Context, row effect.Effect, closed bool) {
			if row.OutcomeKnowledge == effect.Unknown && !closed {
				ev := effect.Evidence{
					Key: row.Key, ReceiverReceiptID: "reconcile-unknown", AdapterID: row.AdapterID,
					Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, Outcome: effect.Unknown,
				}
				publishErr = svc.RecordEffectEvidence(ctx, ev)
				e.unknown = &ev
			}
		},
	}
	if err := errors.Join(reconciler.Step(ctx, 1), publishErr); err != nil {
		return err
	}
	row, err := w.stores.Effects.Get(ctx, e.command.Key)
	if err != nil {
		return err
	}
	if e.abandonedClaim != 0 && row.ReconcileClaim <= e.abandonedClaim {
		return fmt.Errorf("invariant: reconcile did not replace the abandoned claim for %s", row.EffectID)
	}
	switch row.OutcomeKnowledge {
	case effect.Succeeded:
		w.Stats.EffectsReconciled++
		return w.finishEffect(ctx, e)
	case effect.Unknown:
		if err := w.checkEffectBudget(ctx, e, row.Key, usage.BudgetUnknownHeld, 3, 0); err != nil {
			return err
		}
		if (e.scenario == effectUnknown || e.scenario == effectExpired) && e.unknown == nil {
			return fmt.Errorf("invariant: unknown outcome %s was not published", row.EffectID)
		}
		if e.scenario == effectExpired {
			if w.clock.Now().Before(row.ReconcileUntil) {
				return fmt.Errorf("invariant: polling ended before deadline for %s", row.EffectID)
			}
			w.Stats.EffectsExpired++
		}
		w.Stats.EffectsUnknown++
		e.awaitingLate = true
		return nil
	case effect.Pending:
		if e.scenario == effectExpired && row.NextReconcileAt.After(w.clock.Now()) &&
			!row.NextReconcileAt.After(row.ReconcileUntil) && row.ReconcileLeaseUntil.IsZero() {
			e.reconcileAt = row.NextReconcileAt
			return nil
		}
	}
	return fmt.Errorf("invariant: unexpected outcome %s after reconciling %s", row.OutcomeKnowledge, row.EffectID)
}

func (e *simEffect) Dispatch(_ context.Context, row effect.Effect) (*effect.Evidence, error) {
	e.calls++
	if e.scenario != effectKeyedRetry || e.success.Key != row.Key ||
		e.proof.ID != row.ApprovalProofID || e.success.DispatchEpoch != row.DispatchEpoch || row.DeliveryNo != 2 {
		return nil, fmt.Errorf("invariant: unauthorized retry for %s", row.EffectID)
	}
	return e.success, nil
}

func (e *simEffect) Reconcile(_ context.Context, row effect.Effect) (*effect.Evidence, error) {
	if e.scenario.capability().ReconcileMode != v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID || row.Key != e.success.Key {
		return nil, fmt.Errorf("invariant: unsupported poll for %s", row.EffectID)
	}
	e.polls++
	if e.scenario == effectExpired {
		return nil, nil
	}
	return e.success, nil
}

func (e *simEffect) Cancel(_ context.Context, row effect.Effect) (*effect.Evidence, error) {
	if e.scenario != effectPolled || row.CancelDisposition != effect.CancelRequested || row.Key != e.success.Key {
		return nil, fmt.Errorf("invariant: unsupported cancellation for %s", row.EffectID)
	}
	e.cancels++
	return nil, nil
}

func (w *World) checkEffectPlacement(ctx context.Context, key effect.Key) error {
	matches := 0
	for _, part := range w.stores.Shards() {
		hasEffect, err := part.Effects.HasSession(ctx, key.SessionID)
		if err != nil {
			return err
		}
		hasProposal, err := part.ProposalReceipts.HasSession(ctx, key.SessionID)
		if err != nil {
			return err
		}
		if hasEffect != hasProposal {
			return fmt.Errorf("invariant: effect %s and proposal stored on different shards", key.EffectID)
		}
		if hasEffect {
			matches++
		}
	}
	if matches != 1 {
		return fmt.Errorf("invariant: effect %s is stored on %d shards", key.EffectID, matches)
	}
	return nil
}

func (w *World) finishEffect(ctx context.Context, e *simEffect) error {
	key := e.command.Key
	if err := w.checkEffectBudget(ctx, e, key, usage.BudgetSettled, 0, 3); err != nil {
		return err
	}
	row, err := w.stores.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	cancel := effect.CancelNone
	if e.scenario == effectUnknown || e.scenario == effectPolled {
		cancel = effect.CancelRequested
	}
	if e.actions != 1 || row.DeliveryNo != int64(e.calls) || row.OutcomeKnowledge != effect.Succeeded ||
		row.CancelDisposition != cancel || !row.NextReconcileAt.IsZero() || !row.ReconcileLeaseUntil.IsZero() {
		return fmt.Errorf("invariant: inconsistent settled effect %s: %+v, %d actions, %d deliveries", key.EffectID, row, e.actions, e.calls)
	}
	st, err := w.effectSim.svc.Load(ctx, key.SessionID)
	if err != nil {
		return err
	}
	track := st.EffectStates.Get(key.EffectID)
	projectedCancel := v2.CancelDisposition_CANCEL_DISPOSITION_NONE
	if cancel == effect.CancelRequested {
		projectedCancel = v2.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED
	}
	if track.OutcomeKnowledge != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED || track.CancelDisposition != projectedCancel {
		return fmt.Errorf("invariant: projected outcome or cancellation diverged for %s", key.EffectID)
	}
	if st.Closed != nil {
		has, err := w.queue.(workqueue.Inspector).Contains(ctx, key.SessionID)
		if err != nil {
			return err
		}
		if has {
			return fmt.Errorf("invariant: late evidence woke closed session %s", key.SessionID)
		}
		w.Stats.EffectsAfterClose++
	}
	if e.abandonedClaim != 0 {
		w.Stats.EffectsTakeovers++
	}
	if e.scenario == effectQueryableRetry {
		if e.abandonedClaim == 0 || e.calls != 1 || e.polls != 1 {
			return fmt.Errorf("invariant: recovered via %d polls and %d deliveries after a lost receipt", e.polls, e.calls)
		}
		w.Stats.EffectsRecoveredByQuery++
	}
	w.Stats.EffectsKeyedRetries += e.calls - 1
	w.Stats.EffectsPolls += e.polls
	w.Stats.EffectsCancelCalls += e.cancels
	w.Stats.EffectsSucceeded++
	if err := w.fingerprintEffect(ctx, e, row, st); err != nil {
		return err
	}
	if e.scenario != effectDeleted {
		w.effectSim.active = nil
		return nil
	}
	if err := w.drainOutbox(ctx); err != nil {
		return err
	}
	if err := w.effectSim.svc.Delete(ctx, key.SessionID, lifecycle.ReasonErasure, ""); err != nil {
		return err
	}
	w.deleted = append(w.deleted, key.SessionID)
	e.deleteRequested = true
	return nil
}

func (w *World) checkEffectBudget(ctx context.Context, e *simEffect, key effect.Key, state usage.ReservationState, reserved, consumed int64) error {
	b, err := w.stores.Budgets.GetBudget(ctx, e.budget.BusinessLine, e.budget.EndUser, e.budget.RootExecID)
	if err != nil || b.Reserved["calls"] != reserved || b.Consumed["calls"] != consumed {
		return fmt.Errorf("invariant: effect %s budget = %+v, %w", key.EffectID, b, err)
	}
	r, err := w.stores.Budgets.GetReservation(ctx, usage.BudgetReservationKey{BudgetKey: e.budget, EffectID: key.EffectID, Dimension: "calls"})
	if err != nil || r.State != state || r.SessionID != key.SessionID || r.SettledAmount != consumed || r.ReservedAmount != 3 {
		return fmt.Errorf("invariant: effect %s reservation = %+v, %w", key.EffectID, r, err)
	}
	fmt.Fprintf(&w.effectSim.fingerprint, "budget:%s|%s|%d|%d;", r.EffectID, r.State, b.Reserved["calls"], b.Consumed["calls"])
	return nil
}

func (w *World) fingerprintEffect(ctx context.Context, e *simEffect, row effect.Effect, loaded *session.State) error {
	sid := row.SessionID
	replayed, err := w.effectSim.svc.SubmitProposal(ctx, sid, e.proposal, nil)
	if err != nil || !proto.Equal(replayed, e.accepted) {
		return fmt.Errorf("invariant: effect %s proposal replay diverged: %w", row.EffectID, err)
	}
	for _, ev := range []*effect.Evidence{e.unknown, e.success} {
		if ev == nil {
			continue
		}
		if err := w.effectSim.svc.RecordEffectEvidence(ctx, *ev); err != nil {
			return err
		}
		conflict := *ev
		conflict.Untrusted = !ev.Untrusted
		if err := w.effectSim.svc.RecordEffectEvidence(ctx, conflict); !errors.Is(err, effect.ErrConflict) {
			return fmt.Errorf("invariant: effect %s accepted changed provenance: %w", row.EffectID, err)
		}
		conflict = *ev
		conflict.EvidenceRef = "different"
		if err := w.effectSim.svc.RecordEffectEvidence(ctx, conflict); !errors.Is(err, effect.ErrConflict) {
			return fmt.Errorf("invariant: effect %s did not deduplicate receipt %s: %w", row.EffectID, ev.ReceiverReceiptID, err)
		}
	}
	dst := &w.effectSim.fingerprint
	if err := json.NewEncoder(dst).Encode(row); err != nil {
		return err
	}
	events, err := eventlog.ReadAll(ctx, w.log, sid, 0)
	if err != nil {
		return err
	}
	projected, err := session.Reduce(events)
	if err != nil {
		return fmt.Errorf("invariant: log of effect session %s is invalid: %w", sid, err)
	}
	if !statesEqual(loaded, projected) {
		return fmt.Errorf("invariant: loaded effect session %s diverges from full replay at seq %d", sid, projected.Seq)
	}
	wantReceipts := 1
	if e.unknown != nil {
		wantReceipts++
	}
	if n := countPayload[*v2.Event_EffectEvidenceRecorded](events); n != wantReceipts {
		return fmt.Errorf("invariant: effect %s has %d evidence events, want %d", row.EffectID, n, wantReceipts)
	}
	for _, event := range events {
		wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(event)
		if err != nil {
			return err
		}
		fmt.Fprintf(dst, "%d:%s", len(wire), wire)
	}
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(replayed)
	if err != nil {
		return err
	}
	fmt.Fprintf(dst, "%d:%s", len(wire), wire)
	rows, err := w.stores.Outbox.List(ctx, simEffectBusinessLine)
	if err != nil {
		return err
	}
	for _, envelope := range rows {
		if envelope.SessionID == sid {
			w.observeEnvelope(envelope)
			if err := json.NewEncoder(dst).Encode(envelope); err != nil {
				return err
			}
		}
	}
	return w.checkOutbox()
}

func countPayload[T any](events []*v2.Event) int {
	n := 0
	for _, e := range events {
		if _, ok := e.GetPayload().(T); ok {
			n++
		}
	}
	return n
}
