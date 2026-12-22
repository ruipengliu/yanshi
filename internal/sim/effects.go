package sim

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/ids"
	"yanshi/internal/jcs"
	"yanshi/internal/lifecycle"
	"yanshi/internal/revocation"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
)

type effectScenario uint8

const (
	effectDelivered effectScenario = iota
	effectKeyedRetry
	effectPolled
	effectUnknown
	effectClosed
	effectDeleted
	effectExpired
	effectCancelled
	effectApprovalExpired
	effectNodeReceipt
)

func (s effectScenario) capability() *v1.AdapterCapabilitySpec {
	spec := &v1.AdapterCapabilitySpec{
		CapabilityId: "transfer", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
		IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_NONE,
		ReconcileMode:   v1.ReconcileMode_RECONCILE_MODE_NONE,
		CancelMode:      v1.CancelMode_CANCEL_MODE_NONE,
	}
	switch s {
	case effectKeyedRetry:
		spec.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		spec.IdempotencyWindowSeconds = 240
	case effectPolled:
		spec.CancelMode = v1.CancelMode_CANCEL_MODE_REQUEST
	}
	switch s {
	case effectPolled, effectClosed, effectDeleted, effectExpired:
		spec.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
	}
	return spec
}

type effectSimulation struct {
	core        *app.Core
	adapters    map[string]effect.AdapterClient
	svc         *service.Service
	remaining   []effectScenario
	active      *simEffect
	sessions    []string
	owners      map[string]string
	fingerprint bytes.Buffer
}

type simEffect struct {
	scenario effectScenario
	command  effect.ApprovalInput
	proof    effect.ApprovalProof
	proposal *v1.Proposal
	accepted *v1.SubmitProposalResponse
	budget   usage.BudgetKey

	// 回执和动作计数由接收方保存，对账 Worker 丢失租约时仍可读取。
	success, unknown               *effect.Evidence
	calls, actions, polls, cancels int
	reconcileAt                    time.Time
	abandonedClaim                 int64
	deleteRequested                bool
	awaitingLate                   bool
}

func (w *World) initEffects() error {
	keys, err := auth.NewKernelKeyring(w.clock, effect.MaxApprovalTTL)
	if err != nil {
		return err
	}
	for _, purpose := range []auth.Purpose{auth.PurposeStepToken, auth.PurposeApprovalProof} {
		if err := keys.GenerateKey(purpose, "bl", string(purpose)); err != nil {
			return err
		}
	}
	resolve := func(context.Context, *session.State, *v1.EffectIntent) (service.EffectPolicy, error) {
		scenario := w.effectSim.active.scenario
		window := 4 * time.Minute
		if scenario == effectExpired {
			window = 8 * time.Second
		}
		if scenario == effectApprovalExpired {
			window = 3 * time.Second
		}
		return service.EffectPolicy{AdapterID: scenario.adapterID(),
			Capability: scenario.capability(), ReconcileUntil: w.clock.Now().Add(window),
			RequiredParams: []string{"recipient", "amount"}, BudgetCharges: map[string]int64{"calls": 3}}, nil
	}
	// 两种事务后端共用原始存储。旧 Worker 的追加故障仍由原对象图注入。
	w.effectSim.adapters = map[string]effect.AdapterClient{}
	w.effectSim.core = app.NewCore(w.stores, app.Options{
		EffectAdapters: w.effectSim.adapters,
		Clock:          w.clock, IDs: func(prefix string) ids.Generator { return ids.Sequential("effect-" + prefix) },
		Agents: w.agents, Blobs: artifact.NewMemBlobs(), KernelKeys: keys, ResolveEffect: resolve,
	})
	w.effectSim.svc = w.effectSim.core.Service
	plan := []effectScenario{effectDelivered}
	if w.opts.Faults {
		plan = append(plan, effectKeyedRetry, effectPolled, effectUnknown, effectClosed, effectDeleted, effectExpired, effectCancelled, effectApprovalExpired, effectNodeReceipt)
	}
	w.effectRNG.Shuffle(len(plan), func(i, j int) { plan[i], plan[j] = plan[j], plan[i] })
	w.effectSim.remaining = plan
	w.effectSim.owners = make(map[string]string)
	return nil
}

func (w *World) startEffect(ctx context.Context, e *simEffect) error {
	svc := w.effectSim.svc
	user := fmt.Sprintf("effect-user-%d", e.scenario)
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: user, Agent: "sim"})
	if err != nil {
		return err
	}
	w.effectSim.sessions = append(w.effectSim.sessions, sid)
	w.effectSim.owners[sid] = user
	execID, err := ids.WithSession("exec", "transfer", sid)
	if err != nil {
		return err
	}
	e.budget = usage.BudgetKey{BusinessLine: "bl", EndUser: user, RootExecID: execID}
	if err := w.stores.Budgets.InitBudget(ctx, "bl", user, execID, sid, map[string]int64{"calls": 3}, w.clock.Now()); err != nil {
		return err
	}
	if e.scenario == effectDeleted {
		now := w.clock.Now()
		if _, err := w.stores.Revocations.Revoke(ctx, revocation.Record{
			Key:       revocation.Key{BusinessLine: "bl", EndUser: user, Kind: "input", ID: "source"},
			SessionID: sid, MinValidEpoch: 2, RevokedAt: now, UpdatedAt: now, Reason: "sim",
		}); err != nil {
			return err
		}
	}
	st, err := svc.Load(ctx, sid)
	if err != nil {
		return err
	}
	if err := svc.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: execID, BizVersion: "v1", ExecEpoch: 1},
	}}); err != nil {
		return err
	}
	req, err := svc.BuildDecideRequest(ctx, st, execID)
	if err != nil {
		return err
	}
	params := []byte(fmt.Sprintf(`{"recipient":"alice","amount":"%d"}`, 1+w.effectRNG.IntN(100)))
	digest, err := jcs.ParamsSHA256(params)
	if err != nil {
		return err
	}
	intent := &v1.EffectIntent{IntentId: "send", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId: "transfer", CapabilityVersion: "v1", Recipient: "alice", Resource: "https://sim.example/transfers",
		ParamsJson: params, SafetyProjection: &v1.SafetyProjection{Recipient: "alice", PayloadSha256: digest}}
	e.proposal = &v1.Proposal{ProposalId: "transfer", ExecId: req.ExecId, ExecEpoch: req.ExecEpoch,
		ExpectedStateRev: req.StateRev, ConsumedSeq: req.FactsThrough, Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE}, Intents: []*v1.EffectIntent{intent}}
	var orphan effect.Key
	if e.scenario == effectCancelled {
		orphan, err = w.loseReservationReply(ctx, e, st)
		if err != nil {
			return err
		}
	}
	e.accepted, err = svc.SubmitProposal(ctx, sid, e.proposal, nil)
	if err != nil {
		return err
	}
	if e.accepted.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED ||
		e.accepted.GetEffectIdsByIntent()[intent.IntentId] == "" {
		return fmt.Errorf("invariant: proposal for session %s did not create an effect", sid)
	}
	w.Stats.EffectsProposed++
	key := effect.Key{SessionID: sid, EffectID: e.accepted.EffectIdsByIntent[intent.IntentId]}
	e.command = effect.ApprovalInput{ApprovalTarget: effect.ApprovalTarget{Key: key, Audience: e.scenario.adapterID(), Domain: "bl",
		CapabilityID: intent.CapabilityId, CapabilityVersion: intent.CapabilityVersion, Resource: intent.Resource,
		Recipient: intent.Recipient, Approver: "sim-approver"}, ParamsJSON: params, Projection: intent.SafetyProjection}
	if e.scenario == effectApprovalExpired {
		return w.expireApprovedEffect(ctx, e)
	}
	if e.scenario == effectCancelled {
		if err := w.checkEffectBudget(ctx, e, orphan, usage.BudgetReleasedUnstarted, 3, 0); err != nil {
			return err
		}
		if err := w.checkEffectBudget(ctx, e, key, usage.BudgetReserved, 3, 0); err != nil {
			return err
		}
		w.Stats.EffectsBudgetTakeover++
		original := svc.Budgets
		svc.Budgets = offlineRelease{original}
		err := svc.CancelEffect(ctx, sid, key.EffectID)
		svc.Budgets = original
		if !errors.Is(err, errOfflineSettlement) {
			return fmt.Errorf("invariant: release fault missed: %v", err)
		}
		if err := w.checkEffectBudget(ctx, e, key, usage.BudgetReserved, 3, 0); err != nil {
			return err
		}
		if err := svc.ReconcileBudgets(ctx, 16); err != nil {
			return err
		}
		if err := w.checkEffectBudget(ctx, e, key, usage.BudgetReleasedUnstarted, 0, 0); err != nil {
			return err
		}
		w.Stats.EffectsBudgetReleased++
		if err := svc.CancelEffect(ctx, sid, key.EffectID); err != nil {
			return err
		}
		row, err := w.stores.Effects.Get(ctx, key)
		if err != nil || row.CancelDisposition != effect.CancelledBeforeDispatch || row.DispatchStage == effect.DispatchStarted {
			return fmt.Errorf("invariant: effect cancelled before dispatch: %+v, %v", row, err)
		}
		if err := w.checkEffectBudget(ctx, e, key, usage.BudgetReleasedUnstarted, 0, 0); err != nil {
			return err
		}
		w.Stats.EffectsCancelled++
		w.effectSim.active = nil
		return nil
	}
	e.proof, err = svc.EffectApproval.Sign(ctx, svc.KernelKeys, e.command, effect.MaxApprovalTTL)
	if err != nil {
		return err
	}
	if w.opts.CompareShards {
		// 每个分片版本都必须只在 Session 的实际归属片保留账本。
		if err := w.checkEffectPlacement(ctx, key); err != nil {
			return err
		}
	}
	lost := errors.New("sim: lost effect reply")
	adapter := service.EffectDispatchAdapter{ID: e.command.Audience, Command: e.command,
		Dispatch: func(ctx context.Context, row effect.Effect, in effect.ApprovalInput, proof effect.ApprovalProof) (*effect.Evidence, error) {
			if row.ApprovalProofID != proof.ID || proof != e.proof || in.Key != key {
				return nil, fmt.Errorf("invariant: first dispatch changed the approval or effect identity")
			}
			events, err := w.log.Read(ctx, sid, e.accepted.AcceptedSeq, 2)
			if err != nil {
				return nil, err
			}
			if len(events) != 2 || events[0].GetApprovalRequested().GetCallId() != row.EffectID || events[1].GetEffectDispatched().GetEffectId() != row.EffectID {
				return nil, fmt.Errorf("invariant: effect %s sent before dispatch commit", row.EffectID)
			}
			e.calls++
			if e.scenario == effectNodeReceipt {
				return nil, w.deliverUnknownNodeReceipt(ctx, e, row)
			}
			e.actions++
			e.success = &effect.Evidence{Key: row.Key, ReceiverReceiptID: "success", AdapterID: row.AdapterID,
				Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, Outcome: effect.Succeeded}
			if e.scenario == effectDelivered {
				return e.success, nil
			}
			return nil, lost
		}}
	err = svc.DispatchEffect(ctx, sid, key.EffectID, adapter, e.proof)
	if e.scenario == effectNodeReceipt {
		if err != nil {
			return err
		}
		w.Stats.EffectsDispatched++
		e.awaitingLate = true
		return nil
	}
	if e.scenario == effectDelivered {
		if err != nil {
			return err
		}
		w.Stats.EffectsDispatched++
		return w.finishEffect(ctx, e)
	}
	if !errors.Is(err, lost) {
		return fmt.Errorf("effect %s dispatch: expected lost reply, got %v", key.EffectID, err)
	}
	w.Stats.EffectsDispatched++
	w.Stats.EffectsRepliesLost++
	if e.scenario == effectPolled || e.scenario == effectUnknown {
		row, err := w.stores.Effects.RequestCancel(ctx, key)
		if err != nil {
			return err
		}
		if row.CancelDisposition != effect.CancelRequested || row.OutcomeKnowledge != effect.Pending {
			return fmt.Errorf("invariant: cancelling %s changed delivery knowledge: %+v", key.EffectID, row)
		}
		w.Stats.EffectsCancelled++
	}
	if e.scenario == effectClosed || e.scenario == effectDeleted {
		if err := svc.Close(ctx, sid, "sim", "effect in flight"); err != nil {
			return err
		}
		w.closed = append(w.closed, sid)
		if err := w.queue.Remove(ctx, sid); err != nil {
			return err
		}
	}
	row, err := w.stores.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	e.reconcileAt = row.NextReconcileAt.Add(time.Duration(w.effectRNG.IntN(3)) * time.Second)
	return nil
}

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
			return fmt.Errorf("invariant: late evidence for deleted effect %s: %v", key.EffectID, err)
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
		// 未知已在上一轮发布，接收方现在才补交原始成功回执。
		if err := w.effectSim.svc.RecordEffectEvidence(ctx, *e.success); err != nil {
			return err
		}
		return w.finishEffect(ctx, e)
	}
	if e.abandonedClaim == 0 && (e.scenario == effectKeyedRetry || e.scenario == effectPolled) {
		// 第一个 Worker 在取得租约后崩溃，使下一轮必须等待租约到期。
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
	reconciler := effect.Reconciler{Clock: w.clock, Effects: svc.Effects, Adapter: e,
		SessionStatus: svc.EffectSessionStatus, Tracer: svc.Tracer,
		AuthorizeDispatch: func(ctx context.Context, row effect.Effect) (effect.VerifiedApproval, error) {
			return svc.EffectApproval.VerifyDispatch(ctx, svc.KernelKeys, e.proof.Token, e.command)
		},
		RecordEvidence: svc.RecordEffectEvidence,
		OnOutcome: func(ctx context.Context, row effect.Effect, closed bool) {
			if row.OutcomeKnowledge == effect.Unknown && !closed {
				// 对账器的未知通知来自本地对账结论，使用独立于接收方的事实 ID。
				ev := effect.Evidence{Key: row.Key, ReceiverReceiptID: "reconcile-unknown", AdapterID: row.AdapterID,
					Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, Outcome: effect.Unknown}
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
		// 时钟跨过截止时间时，对账器可能在关闭后结束，仍可接收迟到证据。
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

// Dispatch 仅处理重投。该接收方持久保留原 effect_id 的结算结果。
func (e *simEffect) Dispatch(_ context.Context, row effect.Effect) (*effect.Evidence, error) {
	e.calls++
	if e.scenario != effectKeyedRetry || e.success.Key != row.Key ||
		e.proof.ID != row.ApprovalProofID || e.success.DispatchEpoch != row.DispatchEpoch || row.DeliveryNo != 2 {
		return nil, fmt.Errorf("invariant: unauthorized retry for %s", row.EffectID)
	}
	return e.success, nil
}

func (e *simEffect) Reconcile(_ context.Context, row effect.Effect) (*effect.Evidence, error) {
	if e.scenario.capability().ReconcileMode != v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID || row.Key != e.success.Key {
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
	return nil, nil // 接收方已经结算，不能证明从未执行。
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
	track := st.EffectStates[key.EffectID]
	projectedCancel := v1.CancelDisposition_CANCEL_DISPOSITION_NONE
	if cancel == effect.CancelRequested {
		projectedCancel = v1.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED
	}
	if track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED || track.CancelDisposition != projectedCancel {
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
	// 消费与核对末条证据后才触发删除，避免快速清理掩盖漏写的信封。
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
		return fmt.Errorf("invariant: effect %s budget = %+v, %v", key.EffectID, b, err)
	}
	r, err := w.stores.Budgets.GetReservation(ctx, usage.BudgetReservationKey{BudgetKey: e.budget, EffectID: key.EffectID, Dimension: "calls"})
	if err != nil || r.State != state || r.SessionID != key.SessionID || r.SettledAmount != consumed || r.ReservedAmount != 3 {
		return fmt.Errorf("invariant: effect %s reservation = %+v, %v", key.EffectID, r, err)
	}
	fmt.Fprintf(&w.effectSim.fingerprint, "budget:%s|%s|%d|%d;", r.EffectID, r.State, b.Reserved["calls"], b.Consumed["calls"])
	return nil
}

func (w *World) fingerprintEffect(ctx context.Context, e *simEffect, row effect.Effect, loaded *session.State) error {
	sid := row.SessionID
	// 重放走实际存储的提案回执。
	replayed, err := w.effectSim.svc.SubmitProposal(ctx, sid, e.proposal, nil)
	if err != nil || !proto.Equal(replayed, e.accepted) {
		return fmt.Errorf("invariant: effect %s proposal replay diverged: %v", row.EffectID, err)
	}
	for _, ev := range []*effect.Evidence{e.unknown, e.success} {
		if ev == nil {
			continue
		}
		if err := w.effectSim.svc.RecordEffectEvidence(ctx, *ev); err != nil {
			return err
		}
		conflict := *ev
		conflict.EvidenceRef = "different"
		if err := w.effectSim.svc.RecordEffectEvidence(ctx, conflict); !errors.Is(err, effect.ErrConflict) {
			return fmt.Errorf("invariant: effect %s did not deduplicate receipt %s: %v", row.EffectID, ev.ReceiverReceiptID, err)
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
	if !session.Equal(loaded, projected) {
		return fmt.Errorf("invariant: loaded effect session %s diverges from full replay at seq %d", sid, projected.Seq)
	}
	wantReceipts := 1
	if e.unknown != nil {
		wantReceipts++
	}
	if n := countPayload[*v1.Event_EffectEvidenceRecorded](events); n != wantReceipts {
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

	rows, err := w.stores.Outbox.List(ctx, "bl")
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
