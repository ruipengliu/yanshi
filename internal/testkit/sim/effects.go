package sim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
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
	effectQueryableRetry
	effectNodeReceipt
)

func (s effectScenario) capability() *v2.AdapterCapabilitySpec {
	spec := &v2.AdapterCapabilitySpec{
		CapabilityId: "transfer", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
		IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE,
		ReconcileMode:   v2.ReconcileMode_RECONCILE_MODE_NONE,
		CancelMode:      v2.CancelMode_CANCEL_MODE_NONE,
	}
	switch s {
	case effectKeyedRetry, effectQueryableRetry:
		spec.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		spec.IdempotencyWindowSeconds = 240
	case effectPolled:
		spec.CancelMode = v2.CancelMode_CANCEL_MODE_REQUEST
	}
	switch s {
	case effectQueryableRetry, effectPolled, effectClosed, effectDeleted, effectExpired:
		spec.ReconcileMode = v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
	}
	return spec
}

type effectSimulation struct {
	core        *wiring.Kernel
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
	proposal *v2.Proposal
	accepted *v2.SubmitProposalResponse
	budget   usage.BudgetKey

	success, unknown               *effect.Evidence
	calls, actions, polls, cancels int
	reconcileAt                    time.Time
	abandonedClaim                 int64
	deleteRequested                bool
	awaitingLate                   bool
}

// 每个场景独占一个能力目录，节点回执场景只走内置设备目录。
type simAdapterCatalog struct {
	sim      *effectSimulation
	catalogs map[effectScenario]*wiring.StaticAdapterCatalog
}

func (c simAdapterCatalog) current() *wiring.StaticAdapterCatalog {
	if c.sim.active == nil {
		return nil
	}
	return c.catalogs[c.sim.active.scenario]
}

func (c simAdapterCatalog) List(ctx context.Context, bl, id, version string) ([]wiring.AdapterRegistration, error) {
	if catalog := c.current(); catalog != nil {
		return catalog.List(ctx, bl, id, version)
	}
	return nil, nil
}

func (c simAdapterCatalog) Resolve(ctx context.Context, q wiring.AdapterLookup) (wiring.AdapterRegistration, error) {
	if catalog := c.current(); catalog != nil {
		return catalog.Resolve(ctx, q)
	}
	return wiring.AdapterRegistration{}, wiring.ErrAdapterNotFound
}

func (w *World) initEffects() error {
	keys, err := auth.NewKernelKeyring(w.clock, effect.MaxApprovalTTL)
	if err != nil {
		return err
	}
	for _, purpose := range []auth.Purpose{auth.PurposeStepToken, auth.PurposeApprovalProof} {
		if err := keys.GenerateKey(purpose, simEffectBusinessLine, string(purpose)); err != nil {
			return err
		}
	}
	tgt, err := w.targets.Resolve(simEffectBusinessLine, simTargetID, "")
	if err != nil {
		return err
	}
	tgt.Capabilities = []string{"device:transfer"}
	targets, err := target.NewRegistry(tgt)
	if err != nil {
		return err
	}
	catalog := simAdapterCatalog{sim: &w.effectSim, catalogs: make(map[effectScenario]*wiring.StaticAdapterCatalog)}
	for scenario := effectDelivered; scenario < effectNodeReceipt; scenario++ {
		local := true
		reg := wiring.AdapterRegistration{
			AdapterID: scenario.adapterID(), ReceiverID: "alice", BusinessLine: simEffectBusinessLine, TargetID: simTargetID,
			Recipient: "alice", Resource: "https://sim.example/transfers", Spec: scenario.capability(),
			Risk: v2.Risk_RISK_HIGH, ApprovalMode: wiring.ApprovalModeAlways, ApprovalParams: []string{"recipient", "amount"},
			PolicyVersion: "v1", ExitKind: policy.ExitCapabilityAdapter, LocalDestination: &local,
		}
		regs := []wiring.AdapterRegistration{reg}
		if scenario == effectKeyedRetry {
			// 受控信封恢复测试的独立资源。
			reg.Resource = "account"
			regs = append(regs, reg)
		}
		catalog.catalogs[scenario], err = wiring.NewStaticAdapterCatalog(regs...)
		if err != nil {
			return err
		}
	}
	resolve := func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		scenario := w.effectSim.active.scenario
		window := 4 * time.Minute
		if scenario == effectExpired {
			window = 8 * time.Second
		}
		if scenario == effectApprovalExpired {
			window = 3 * time.Second
		}
		return service.EffectPolicy{
			LocalDestination: true,
			ReconcileUntil:   w.clock.Now().Add(window),
			BudgetCharges:    map[string]int64{"calls": 3},
		}, nil
	}
	w.effectSim.adapters = map[string]effect.AdapterClient{}
	w.effectSim.core = wiring.New(w.stores, wiring.Options{
		EffectAdapters: w.effectSim.adapters,
		Clock:          w.clock,
		IDs:            func(prefix string) ids.Generator { return ids.Sequential("effect-" + prefix) },
		Targets:        targets,
		Blobs:          artifact.NewMemBlobs(),
		Security:       wiring.SecurityOptions{KernelKeys: keys},
	}.WithAdapterPolicy(catalog, resolve))
	w.effectSim.svc = w.effectSim.core.Service
	plan := []effectScenario{effectDelivered}
	if w.opts.Faults {
		plan = append(plan, effectKeyedRetry, effectQueryableRetry, effectPolled, effectUnknown, effectClosed, effectDeleted, effectExpired, effectCancelled, effectApprovalExpired, effectNodeReceipt)
	}
	w.effectRNG.Shuffle(len(plan), func(i, j int) { plan[i], plan[j] = plan[j], plan[i] })
	w.effectSim.remaining = plan
	w.effectSim.owners = make(map[string]string)
	return nil
}

func (w *World) startEffect(ctx context.Context, e *simEffect) error {
	svc := w.effectSim.svc
	user := fmt.Sprintf("effect-user-%d", e.scenario)
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: simEffectBusinessLine, EndUser: user, TargetID: simTargetID})
	if err != nil {
		return err
	}
	w.effectSim.sessions = append(w.effectSim.sessions, sid)
	w.effectSim.owners[sid] = user
	execID, err := ids.WithSession("exec", "transfer", sid)
	if err != nil {
		return err
	}
	e.budget = usage.BudgetKey{BusinessLine: simEffectBusinessLine, EndUser: user, RootExecID: execID}
	if err := w.stores.Budgets.InitBudget(ctx, simEffectBusinessLine, user, execID, sid, map[string]int64{"calls": 3}, w.clock.Now()); err != nil {
		return err
	}
	if e.scenario == effectDeleted {
		now := w.clock.Now()
		if _, err := w.stores.Revocations.Revoke(ctx, revocation.Record{
			Key:       revocation.Key{BusinessLine: simEffectBusinessLine, EndUser: user, Kind: "input", ID: "source"},
			SessionID: sid, MinValidEpoch: 2, RevokedAt: now, UpdatedAt: now, Reason: "sim",
		}); err != nil {
			return err
		}
	}
	st, err := svc.Load(ctx, sid)
	if err != nil {
		return err
	}
	if err := svc.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{
		ExecutionStarted: &v2.ExecutionStarted{ExecId: execID, BizVersion: "v1", ExecEpoch: 1},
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
	intent := &v2.EffectIntent{
		IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId: "transfer", CapabilityVersion: "v1", Recipient: "alice", Resource: "https://sim.example/transfers",
		ParamsJson: params, SafetyProjection: &v2.SafetyProjection{Recipient: "alice", PayloadSha256: digest},
	}
	if e.scenario == effectNodeReceipt {
		_, _, err := w.stores.Dir.Register(ctx, node.Info{
			Scope: node.Scope{BusinessLine: simEffectBusinessLine, EndUser: user}, NodeID: intent.Recipient, Label: "sim",
			Capabilities: []*v2.CapabilitySpec{{Name: intent.CapabilityId, Risk: v2.Risk_RISK_HIGH}},
		})
		if err != nil {
			return err
		}
		versions, err := svc.CapabilityScope(ctx, st)
		if err != nil {
			return err
		}
		if len(versions) != 1 {
			return fmt.Errorf("sim: expected one device capability, got %d", len(versions))
		}
		intent.CapabilityVersion = versions[0].CapabilityVersion
	}
	e.proposal = &v2.Proposal{
		ProposalId: "transfer", ExecId: req.ExecId, ExecEpoch: req.ExecEpoch,
		ExpectedStateRev: req.StateRev, ConsumedSeq: req.FactsThrough, Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE}, Intents: []*v2.EffectIntent{intent},
	}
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
	if e.accepted.GetStatus() != v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED ||
		e.accepted.GetEffectIdsByIntent()[intent.IntentId] == "" {
		return fmt.Errorf("invariant: proposal for session %s did not create an effect", sid)
	}
	w.Stats.EffectsProposed++
	key := effect.Key{SessionID: sid, EffectID: e.accepted.EffectIdsByIntent[intent.IntentId]}
	row, err := w.stores.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	e.command = effect.ApprovalInput{
		ApprovalTarget: effect.ApprovalTarget{
			Key: key, Audience: e.scenario.adapterID(), Domain: simEffectBusinessLine,
			CapabilityID: intent.CapabilityId, CapabilityVersion: intent.CapabilityVersion,
			Resource: intent.Resource, Recipient: intent.Recipient, Approver: "sim-approver",
			RevocationEpoch: row.AuthorizationEpoch,
		},
		ParamsJSON: params, Projection: intent.SafetyProjection,
	}
	if e.scenario == effectApprovalExpired {
		return w.expireApprovedEffect(ctx, e)
	}
	if e.scenario == effectCancelled {
		return w.runCancelledEffect(ctx, e, orphan, key)
	}
	return w.dispatchSimEffect(ctx, e, key)
}

func (w *World) runCancelledEffect(ctx context.Context, e *simEffect, orphan, key effect.Key) error {
	svc := w.effectSim.svc
	if err := w.checkEffectBudget(ctx, e, orphan, usage.BudgetReleasedUnstarted, 3, 0); err != nil {
		return err
	}
	if err := w.checkEffectBudget(ctx, e, key, usage.BudgetReserved, 3, 0); err != nil {
		return err
	}
	w.Stats.EffectsBudgetTakeover++
	original := svc.Budgets
	svc.Budgets = offlineRelease{original}
	err := svc.CancelEffect(ctx, key.SessionID, key.EffectID)
	svc.Budgets = original
	if !errors.Is(err, errOfflineSettlement) {
		return fmt.Errorf("invariant: release fault missed: %w", err)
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
	if err := svc.CancelEffect(ctx, key.SessionID, key.EffectID); err != nil {
		return err
	}
	row, err := w.stores.Effects.Get(ctx, key)
	if err != nil || row.CancelDisposition != effect.CancelledBeforeDispatch || row.DispatchStage == effect.DispatchStarted {
		return fmt.Errorf("invariant: effect cancelled before dispatch: %+v, %w", row, err)
	}
	if err := w.checkEffectBudget(ctx, e, key, usage.BudgetReleasedUnstarted, 0, 0); err != nil {
		return err
	}
	w.Stats.EffectsCancelled++
	w.effectSim.active = nil
	return nil
}

func (w *World) dispatchSimEffect(ctx context.Context, e *simEffect, key effect.Key) error {
	svc := w.effectSim.svc
	sid := key.SessionID
	var err error
	e.proof, err = svc.EffectApproval.Sign(ctx, svc.KernelKeys, e.command, effect.MaxApprovalTTL)
	if err != nil {
		return err
	}
	if w.opts.CompareShards {
		if err := w.checkEffectPlacement(ctx, key); err != nil {
			return err
		}
	}
	lost := errors.New("sim: lost effect reply")
	adapter := service.EffectDispatchAdapter{
		ID: e.command.Audience, Command: e.command,
		Dispatch: func(ctx context.Context, row effect.Effect, in effect.ApprovalInput, proof effect.ApprovalProof) (*effect.Evidence, error) {
			if row.ApprovalProofID != proof.ID || proof != e.proof || in.Key != key {
				return nil, fmt.Errorf("invariant: first dispatch changed the approval or effect identity")
			}
			events, err := w.log.Read(ctx, sid, e.accepted.AcceptedSeq, 2)
			if err != nil {
				return nil, err
			}
			if len(events) != 2 || events[0].GetApprovalRequested().GetEffectId() != row.EffectID || events[1].GetEffectDispatched().GetEffectId() != row.EffectID {
				return nil, fmt.Errorf("invariant: effect %s sent before dispatch commit", row.EffectID)
			}
			e.calls++
			if e.scenario == effectNodeReceipt {
				return nil, w.deliverUnknownNodeReceipt(ctx, e, row)
			}
			e.actions++
			e.success = &effect.Evidence{
				Key: row.Key, ReceiverReceiptID: "success", AdapterID: row.AdapterID,
				Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, Outcome: effect.Succeeded,
			}
			if e.scenario == effectDelivered {
				return e.success, nil
			}
			return nil, lost
		},
	}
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
		return fmt.Errorf("effect %s dispatch: expected lost reply, got %w", key.EffectID, err)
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
