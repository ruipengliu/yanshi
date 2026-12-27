package e2e

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/outboxtest"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	adaptercore "github.com/ruipengliu/yanshi/sdk/go/adapter"
)

const (
	goldenLine     = "payments"
	goldenUser     = "customer"
	goldenAdapter  = "payments-receiver"
	goldenExec     = "payment-execution"
	goldenApprover = "customer/device-b"
)

func TestGoldenPath1(t *testing.T) {
	t.Parallel()
	t.Run("a2a_recipient", testA2AGolden)
	keyed := v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	none := v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE
	poll := v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
	noPoll := v2.ReconcileMode_RECONCILE_MODE_NONE
	for _, tc := range []struct {
		name string
		idem v2.IdempotencyMode
		poll v2.ReconcileMode
	}{
		{"KEYED_RETRY", keyed, poll},
		{"POLL_BY_EFFECT_ID", none, poll},
		{"NONE", none, noPoll},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGoldenPath(t, tc.idem, tc.poll)
			p := g.approveTransfer(time.Minute)
			// 模拟接收方的查询索引晚于写入，空答时仍须在去重窗口内按原键重投。
			g.receiver.receiptDelayed = tc.idem == keyed
			g.loseFirstReply(p, tc.idem != keyed)
			g.consumeWake()

			switch tc.idem {
			case keyed:
				g.clk.Advance(5 * time.Second)
				inFlight := make(chan struct{})
				resume := make(chan struct{})
				reconciler := g.reconciler(p, func(ctx context.Context) error {
					close(inFlight)
					return goldenWait(ctx, resume)
				}, nil)
				done := make(chan error, 1)
				go func() { done <- reconciler.Step(g.ctx, 1) }()
				goldenMust(t, goldenWait(g.ctx, inFlight))
				// 取消与已发出的重投并发。账本禁止在登记取消后再发起新的重投。
				g.requestCancel(p)
				close(resume)
				goldenMust(t, <-done)
				calls, polls, cancels := g.receiver.transcript()
				if !slices.Equal(polls, []string{p.command.EffectID}) {
					t.Fatalf("expected one lookup before redelivery, got %d", len(polls))
				}
				if len(calls) != 2 || calls[0] != calls[1] || calls[1].proof != p.proof.Token || len(cancels) != 0 {
					t.Fatalf("keyed retry changed effect or approval, or sent after cancellation: calls=%d cancels=%d", len(calls), len(cancels))
				}
			case none:
				reconciler := g.reconciler(p, nil, nil)
				goldenMust(t, reconciler.Step(g.ctx, 1))
				if tc.poll == poll {
					_, polls, cancels := g.receiver.transcript()
					if !slices.Equal(polls, []string{p.command.EffectID}) || !slices.Equal(cancels, polls) {
						t.Fatalf("cancel/poll did not consult the original effect: polls=%v cancels=%v", polls, cancels)
					}
				} else {
					g.assertOutcome(p, effect.Unknown, effect.CancelRequested, 1)
					_, polls, cancels := g.receiver.transcript()
					if len(polls)+len(cancels) != 0 {
						t.Fatalf("unsupported receiver was queried or cancelled: polls=%v cancels=%v", polls, cancels)
					}
					g.assertEvidence(p, "reconcile-unknown", outbox.EffectUnknown, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN)
					g.consumeWake()
					goldenMust(t, g.svc.RecordEffectEvidence(g.ctx, g.receiver.receipt(p.command.EffectID)))
				}
			}
			deliveries := 1
			if tc.idem == keyed {
				deliveries = 2
			}
			g.assertOutcome(p, effect.Succeeded, effect.CancelRequested, deliveries)
			g.assertEvidence(p, "settled", outbox.EffectReconciled, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED)
			g.consumeWake()
		})
	}

	t.Run("closed_and_deleted", func(t *testing.T) {
		g := newGoldenPath(t, keyed, poll)
		p := g.approveTransfer(time.Minute)
		g.loseFirstReply(p, true)
		g.consumeWake()
		goldenMust(t, g.svc.Close(g.ctx, g.sid, goldenUser, "finished"))
		closed := g.state()
		g.assertQueueEmpty()

		g.clk.Advance(5 * time.Second)
		var wasClosed bool
		reconciler := g.reconciler(p, nil, func(closed bool) { wasClosed = closed })
		goldenMust(t, reconciler.Step(g.ctx, 1))
		g.assertOutcome(p, effect.Succeeded, effect.CancelRequested, 1)
		_, polls, cancels := g.receiver.transcript()
		if !wasClosed || !slices.Equal(polls, []string{p.command.EffectID}) || len(cancels) != 0 {
			t.Fatalf("closed reconciliation: closed=%v polls=%v cancels=%v", wasClosed, polls, cancels)
		}
		if seq := g.assertEvidence(p, "settled", outbox.EffectReconciledAfterClose, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED); seq != closed.Seq+1 {
			t.Fatalf("late evidence seq=%d, close seq=%d", seq, closed.Seq)
		}
		g.assertQueueEmpty()
		// 回执的重复送达也不能产生第二条事件或唤醒。
		goldenMust(t, g.svc.RecordEffectEvidence(g.ctx, g.receiver.receipt(p.command.EffectID)))
		g.assertQueueEmpty()
		if head := g.state().Seq; head != closed.Seq+1 {
			t.Fatalf("duplicate evidence advanced event head to %d", head)
		}
		g.deleteAndRejectLate(p)
	})

	t.Run("tampered_recipient_or_amount", func(t *testing.T) {
		for _, tc := range []struct {
			name, recipient, amount string
			changeRecipientBinding  bool
			dispatchErr             error
		}{
			{"amount_only", "alice", "999", false, auth.ErrInvalidKernelToken},
			{"recipient_parameter_only", "mallory", "100", false, auth.ErrInvalidKernelToken},
			{"recipient_and_projection", "mallory", "100", true, effect.ErrInvalid},
		} {
			t.Run(tc.name, func(t *testing.T) {
				g := newGoldenPath(t, none, noPoll)
				p := g.approveTransfer(time.Minute)
				cmd := p.command
				cmd.ParamsJSON, cmd.Projection = g.payment(tc.recipient, tc.amount)
				if tc.changeRecipientBinding {
					cmd.Recipient = tc.recipient
				} else {
					// 保留原批准的目的端，使篡改后的参数进入验签路径。
					cmd.Projection.Recipient = p.command.Projection.Recipient
				}
				g.rejectAtBothBoundaries(p, cmd, g.specFor("transfer"), p.proof, tc.dispatchErr, auth.ErrInvalidKernelToken)
				if g.receiver.actionCount() != 0 {
					t.Fatal("an altered command executed at the receiver")
				}
				goldenMust(t, g.dispatch(g.ctx, p, nil))
				if row := g.row(p); row.OutcomeKnowledge != effect.Succeeded || row.DeliveryNo != 1 || g.receiver.actionCount() != 1 {
					t.Fatal("the original approval did not execute exactly once after rejecting the altered command")
				}
			})
		}
	})

	t.Run("expired_approval", func(t *testing.T) {
		g := newGoldenPath(t, none, noPoll)
		p := g.approveTransfer(10 * time.Second)
		g.clk.Advance(11 * time.Second)
		g.rejectAtBothBoundaries(p, p.command, g.specFor("transfer"), p.proof, auth.ErrInvalidKernelToken, auth.ErrInvalidKernelToken)
	})

	t.Run("substituted_receiver_version_resource_or_audience", func(t *testing.T) {
		g := newGoldenPath(t, none, noPoll)
		p := g.approveTransfer(time.Minute)
		for _, tc := range []struct {
			name   string
			change func(*effect.ApprovalInput, *v2.AdapterCapabilitySpec)
		}{
			{"receiver", func(c *effect.ApprovalInput, _ *v2.AdapterCapabilitySpec) {
				c.Recipient = "other-receiver"
				c.Projection = proto.CloneOf(c.Projection)
				c.Projection.Recipient = c.Recipient
			}},
			{"capability_version", func(c *effect.ApprovalInput, s *v2.AdapterCapabilitySpec) {
				c.CapabilityVersion, s.CapabilityVersion = "v2", "v2"
			}},
			{"resource", func(c *effect.ApprovalInput, _ *v2.AdapterCapabilitySpec) {
				c.Resource = "https://other.example/transfers"
			}},
			{"audience", func(c *effect.ApprovalInput, _ *v2.AdapterCapabilitySpec) { c.Audience = "other-adapter" }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cmd, spec := p.command, g.specFor("transfer")
				tc.change(&cmd, spec)
				if cmd.Audience != p.command.Audience {
					rejected := p
					rejected.command = cmd
					goldenError(t, g.dispatch(g.ctx, rejected, nil), service.ErrInvalid)
				}
				before := g.receiver.actionCount()
				_, err := g.receiver.deliver(g.ctx, cmd, spec, p.proof, g.deadline, 1)
				goldenError(t, err, auth.ErrInvalidKernelToken)
				if g.receiver.actionCount() != before {
					t.Fatal("substituted approval triggered an action")
				}
			})
		}
		goldenMust(t, g.dispatch(g.ctx, p, nil))
	})

	t.Run("same_proposal_id_different_command", func(t *testing.T) {
		g := newGoldenPath(t, none, noPoll)
		p := g.approveTransfer(time.Minute)
		conflict := proto.CloneOf(p.proposal)
		intent := conflict.Intents[0]
		intent.ParamsJson, intent.SafetyProjection = g.payment("alice", "999")
		before := g.state().Seq
		_, err := g.svc.SubmitProposal(g.ctx, g.sid, conflict, nil)
		goldenError(t, err, service.ErrProposalConflict)
		replay, err := g.svc.SubmitProposal(g.ctx, g.sid, p.proposal, nil)
		goldenMust(t, err)
		if !proto.Equal(replay, p.accepted) || g.state().Seq != before || g.receiver.actionCount() != 0 {
			t.Fatal("conflicting proposal changed the accepted result, event log or receiver")
		}
	})

	t.Run("compensation_requires_new_approval", func(t *testing.T) {
		g := newGoldenPath(t, none, noPoll)
		original := g.approveTransfer(time.Minute)
		goldenMust(t, g.dispatch(g.ctx, original, nil))
		refund := g.approve("refund", "refund", original.command.EffectID, time.Minute)
		if refund.command.EffectID == original.command.EffectID || refund.proof.ID == original.proof.ID ||
			g.row(refund).CompensationOf != original.command.EffectID {
			t.Fatal("compensation did not receive a new identity and approval linked to the original action")
		}

		g.rejectAtBothBoundaries(refund, refund.command, g.specFor("refund"), original.proof, auth.ErrInvalidKernelToken, auth.ErrInvalidKernelToken)
		missing := refund.command
		missing.EffectID = ""
		_, err := g.receiver.deliver(g.ctx, missing, g.specFor("refund"), original.proof, g.deadline, 1)
		goldenError(t, err, adaptercore.ErrInvalidBinding)
		reuse := refund
		reuse.command, reuse.proof = missing, original.proof
		goldenError(t, g.dispatch(g.ctx, reuse, nil), service.ErrInvalid)
		_, err = g.receiver.deliver(g.ctx, original.command, g.specFor("transfer"), original.proof, g.deadline, 1)
		goldenError(t, err, adaptercore.ErrReplayConflict)
		if g.receiver.actionCount() != 1 {
			t.Fatal("unapproved compensation or non-keyed replay caused a second action")
		}

		// 接收方独立验签。这里另外对内核账本验证跨效果凭证和 NONE 的重复消费。
		approval := g.svc.EffectApproval
		prior, err := approval.VerifyExecution(g.ctx, g.svc.KernelKeys, original.proof.Token, original.command)
		goldenMust(t, err)
		next, err := approval.VerifyExecution(g.ctx, g.svc.KernelKeys, refund.proof.Token, refund.command)
		goldenMust(t, err)
		adapter := g.adapter(refund)
		deliver := adapter.Dispatch
		adapter.Dispatch = func(ctx context.Context, row effect.Effect, command effect.ApprovalInput, proof effect.ApprovalProof) (*effect.Evidence, error) {
			if err := g.stores.Effects.ConsumeApproval(ctx, row.Key, prior); !errors.Is(err, auth.ErrInvalidKernelToken) {
				return nil, fmt.Errorf("ledger accepted another effect's proof: %w", err)
			}
			if err := g.stores.Effects.ConsumeApproval(ctx, row.Key, next); err != nil {
				return nil, err
			}
			if err := g.stores.Effects.ConsumeApproval(ctx, row.Key, next); !errors.Is(err, effect.ErrReplay) {
				return nil, fmt.Errorf("ledger accepted a repeated non-keyed proof: %w", err)
			}
			return deliver(ctx, row, command, proof)
		}
		goldenMust(t, g.svc.DispatchEffect(g.ctx, g.sid, refund.command.EffectID, adapter, refund.proof))
		if g.row(refund).OutcomeKnowledge != effect.Succeeded || g.receiver.actionCount() != 2 ||
			g.receiver.receipt(refund.command.EffectID).Outcome != effect.Succeeded || g.row(original).OutcomeKnowledge != effect.Succeeded {
			t.Fatal("fresh approval did not settle exactly one compensation alongside the original action")
		}
	})
}

type goldenPath struct {
	t        *testing.T
	ctx      context.Context
	clk      *clock.Fake
	deadline time.Time
	stores   wiring.Stores
	core     *wiring.Kernel
	svc      *service.Service
	sid      string
	spec     *v2.AdapterCapabilitySpec
	verifier *auth.KernelVerifier
	receiver *goldenReceiver
}

func newGoldenPath(t *testing.T, idem v2.IdempotencyMode, poll v2.ReconcileMode) *goldenPath {
	t.Helper()
	return newGoldenPathWithStores(t, idem, poll, wiring.Memory)
}

func newGoldenPathWithStores(t *testing.T, idem v2.IdempotencyMode, poll v2.ReconcileMode, stores func(clock.Clock) wiring.Stores) *goldenPath {
	t.Helper()
	g := &goldenPath{t: t, clk: clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))}
	var cancel context.CancelFunc
	g.ctx, cancel = context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	g.deadline = g.clk.Now().Add(2 * time.Minute)
	g.spec = &v2.AdapterCapabilitySpec{CapabilityVersion: "v1", CanonicalizerVersion: "jcs", IdempotencyMode: idem, ReconcileMode: poll,
		CancelMode: v2.CancelMode_CANCEL_MODE_NONE}
	if idem == v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY {
		g.spec.IdempotencyWindowSeconds = 60
	}
	if poll == v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID {
		g.spec.CancelMode = v2.CancelMode_CANCEL_MODE_REQUEST
	}
	keys, err := auth.NewKernelKeyring(g.clk, effect.MaxApprovalTTL)
	goldenMust(t, err)
	goldenMust(t, keys.GenerateKey(auth.PurposeStepToken, goldenLine, "step"))
	goldenMust(t, keys.GenerateKey(auth.PurposeApprovalProof, goldenLine, "approval"))
	g.verifier, err = auth.NewKernelVerifierFromJWKS(g.clk, effect.MaxApprovalTTL, keys.JWKS())
	goldenMust(t, err)
	g.receiver = &goldenReceiver{
		guard:   adaptercore.ProofGuard{Now: g.clk.Now, Verifier: e2eProofVerifier{g.verifier}, Deduper: &adaptercore.MemDeduper{}},
		settled: make(map[string]effect.Evidence),
	}
	targets, err := target.NewRegistry(&target.Target{BusinessLine: goldenLine, ID: "payments", Version: "1", AllowedModels: []string{"script/any"}})
	goldenMust(t, err)
	g.stores = stores(g.clk)
	g.core = wiring.New(g.stores, wiring.Options{Clock: g.clk, Targets: targets, Blobs: artifact.NewMemBlobs(), Security: wiring.SecurityOptions{KernelKeys: keys, ConsentEnabled: func(string, consent.Kind) bool { return true }},
		ResolveEffect: func(_ context.Context, _ *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
			return service.EffectPolicy{AdapterID: goldenAdapter, Capability: g.specFor(intent.CapabilityId), ReconcileUntil: g.deadline,
				RequiredParams: []string{"recipient", "amount"}}, nil
		},
	})
	g.svc = g.core.Service
	g.sid, err = g.svc.Create(g.ctx, service.CreateRequest{BusinessLine: goldenLine, EndUser: goldenUser, TargetID: "payments"})
	goldenMust(t, err)
	goldenMust(t, g.core.Store.Commit(g.ctx, g.state(), &v2.Event{Payload: &v2.Event_ExecutionStarted{
		ExecutionStarted: &v2.ExecutionStarted{ExecId: goldenExec, BizVersion: "1", ExecEpoch: 1},
	}}))
	return g
}

type goldenPayment struct {
	proposal *v2.Proposal
	accepted *v2.SubmitProposalResponse
	command  effect.ApprovalInput
	proof    effect.ApprovalProof
}

func (g *goldenPath) approveTransfer(ttl time.Duration) goldenPayment {
	g.t.Helper()
	return g.approve("transfer", "transfer", "", ttl)
}

func (g *goldenPath) approve(id, capability, compensationOf string, ttl time.Duration) goldenPayment {
	g.t.Helper()
	// 端 A 发起并提交。端 B 核对由同一参数字节计算的展示清单后批准。
	req, err := g.svc.BuildDecideRequest(g.ctx, g.state(), goldenExec)
	goldenMust(g.t, err)
	_, err = g.verifier.VerifyStepToken(req.StepToken, goldenLine, auth.StepTokenBinding{
		Audience: "model-gateway", SessionID: g.sid, BusinessLine: goldenLine, EndUser: goldenUser,
		ExecID: req.ExecId, ExecEpoch: req.ExecEpoch,
	})
	goldenMust(g.t, err)
	params, projection := g.payment("alice", "100")
	intent := &v2.EffectIntent{IntentId: id, Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId: capability, CapabilityVersion: g.spec.CapabilityVersion, Recipient: "alice",
		Resource: "https://payments.example/" + capability, ParamsJson: params, SafetyProjection: projection,
		CompensationOf: compensationOf}
	proposal := &v2.Proposal{
		ProposalId: id + "-device-a", ExecId: req.ExecId, ExecEpoch: req.ExecEpoch, ExpectedStateRev: req.StateRev,
		ConsumedSeq: req.FactsThrough, Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE}, Intents: []*v2.EffectIntent{intent},
	}
	reply, err := g.svc.SubmitProposal(g.ctx, g.sid, proposal, nil)
	goldenMust(g.t, err)
	effectID := reply.EffectIdsByIntent[id]
	if reply.Status != v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED || effectID == "" {
		g.t.Fatalf("proposal did not create an effect: %v", reply)
	}
	command := effect.ApprovalInput{ApprovalTarget: effect.ApprovalTarget{Key: effect.Key{SessionID: g.sid, EffectID: effectID},
		Audience: goldenAdapter, Domain: goldenLine, CapabilityID: capability, CapabilityVersion: intent.CapabilityVersion,
		Resource: intent.Resource, Recipient: intent.Recipient, Approver: goldenApprover},
		ParamsJSON: params, Projection: projection, RequiredParams: []string{"recipient", "amount"}}
	binding, err := g.svc.EffectApproval.Bind(g.ctx, command)
	goldenMust(g.t, err)
	row, err := g.stores.Effects.Get(g.ctx, command.Key)
	goldenMust(g.t, err)
	command.RevocationEpoch = row.AuthorizationEpoch
	if row.DispatchStage != effect.AwaitingApproval || row.ParamsSHA256 != binding.ParamsSHA256 ||
		row.ProjectionSHA256 != binding.ProjectionSHA256 || !slices.Equal(projection.Texts, []string{"alice USD 100"}) {
		g.t.Fatal("device B could not match the proposed command to its approval display")
	}
	proof, err := g.svc.EffectApproval.Sign(g.ctx, g.svc.KernelKeys, command, ttl)
	goldenMust(g.t, err)
	_, err = g.svc.EffectApproval.VerifyExecution(g.ctx, g.verifier, req.StepToken, command)
	goldenError(g.t, err, auth.ErrInvalidKernelToken)
	return goldenPayment{proposal: proposal, accepted: reply, command: command, proof: proof}
}

func (g *goldenPath) payment(recipient, amount string) ([]byte, *v2.SafetyProjection) {
	g.t.Helper()
	params := []byte(fmt.Sprintf(`{"recipient":%q,"amount":%q}`, recipient, amount))
	hash, err := jcs.ParamsSHA256(params)
	goldenMust(g.t, err)
	return params, &v2.SafetyProjection{Recipient: recipient, PayloadSha256: hash, Texts: []string{fmt.Sprintf("%s USD %s", recipient, amount)}}
}

func (g *goldenPath) specFor(capability string) *v2.AdapterCapabilitySpec {
	spec := proto.CloneOf(g.spec)
	spec.CapabilityId = capability
	return spec
}

func (g *goldenPath) state() *session.State {
	g.t.Helper()
	st, err := g.svc.Load(g.ctx, g.sid)
	goldenMust(g.t, err)
	return st
}

func (g *goldenPath) row(p goldenPayment) effect.Effect {
	g.t.Helper()
	row, err := g.stores.Effects.Get(g.ctx, p.command.Key)
	goldenMust(g.t, err)
	return row
}

func (g *goldenPath) adapter(p goldenPayment) service.EffectDispatchAdapter {
	return service.EffectDispatchAdapter{ID: p.command.Audience, Command: p.command,
		Dispatch: func(ctx context.Context, row effect.Effect, command effect.ApprovalInput, proof effect.ApprovalProof) (*effect.Evidence, error) {
			st, err := g.svc.Load(ctx, g.sid)
			if err != nil {
				return nil, err
			}
			stored, err := g.stores.Effects.Get(ctx, row.Key)
			if err != nil {
				return nil, err
			}
			if !st.EffectStates.Get(row.EffectID).Dispatched || stored.DispatchStage != effect.DispatchStarted || stored.ApprovalProofID != proof.ID {
				return nil, errors.New("receiver called before the effect dispatch and approval were committed")
			}
			return g.receiver.deliver(ctx, command, g.specFor(row.CapabilityID), proof, row.ReconcileUntil, row.DispatchEpoch)
		},
	}
}

func (g *goldenPath) dispatch(ctx context.Context, p goldenPayment, hold func(context.Context) error) error {
	a := g.adapter(p)
	if hold != nil {
		deliver := a.Dispatch
		a.Dispatch = func(ctx context.Context, row effect.Effect, in effect.ApprovalInput, proof effect.ApprovalProof) (*effect.Evidence, error) {
			if _, err := deliver(ctx, row, in, proof); err != nil {
				return nil, err
			}
			return nil, hold(ctx)
		}
	}
	return g.svc.DispatchEffect(ctx, g.sid, p.command.EffectID, a, p.proof)
}

func (g *goldenPath) loseFirstReply(p goldenPayment, cancelWhileInFlight bool) {
	g.t.Helper()
	worker, kill := context.WithCancel(g.ctx)
	defer kill()
	executed := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- g.dispatch(worker, p, func(ctx context.Context) error {
			close(executed)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	goldenMust(g.t, goldenWait(g.ctx, executed))
	if g.receiver.actionCount() != 1 || g.row(p).OutcomeKnowledge != effect.Pending {
		g.t.Fatal("receiver execution and missing kernel evidence did not overlap")
	}
	if cancelWhileInFlight {
		g.requestCancel(p)
	}
	// 直接中止旧 Worker 的在途请求，接收方的结算结果独立留存。
	kill()
	goldenError(g.t, <-done, context.Canceled)
	if row := g.row(p); row.OutcomeKnowledge != effect.Pending || row.DeliveryNo != 1 {
		g.t.Fatalf("worker shutdown unexpectedly settled or resubmitted the effect: %+v", row)
	}
}

func (g *goldenPath) requestCancel(p goldenPayment) {
	g.t.Helper()
	row, err := g.stores.Effects.RequestCancel(g.ctx, p.command.Key)
	goldenMust(g.t, err)
	if row.CancelDisposition != effect.CancelRequested || row.OutcomeKnowledge != effect.Pending {
		g.t.Fatalf("concurrent cancellation replaced the outcome: %+v", row)
	}
}

func (g *goldenPath) reconciler(p goldenPayment, holdRetry func(context.Context) error, onSuccess func(bool)) effect.Reconciler {
	return effect.Reconciler{
		Clock: g.clk, Effects: g.stores.Effects,
		Adapter:       goldenRecovery{receiver: g.receiver, spec: g.specFor(p.command.CapabilityID), payment: p, holdRetry: holdRetry},
		SessionStatus: g.svc.EffectSessionStatus, Tracer: g.svc.Tracer,
		AuthorizeDispatch: func(ctx context.Context, row effect.Effect) (effect.VerifiedApproval, error) {
			if row.Key != p.command.Key || row.ApprovalProofID != p.proof.ID {
				return effect.VerifiedApproval{}, effect.ErrInvalid
			}
			return g.svc.EffectApproval.VerifyDispatch(ctx, g.svc.KernelKeys, p.proof.Token, p.command)
		},
		RecordEvidence: g.svc.RecordEffectEvidence,
		OnOutcome: func(ctx context.Context, row effect.Effect, closed bool) {
			switch row.OutcomeKnowledge {
			case effect.Unknown:
				// 当前对账器通过回调交付未知结论。走证据入口才能原子写事实和出站信封。
				err := g.svc.RecordEffectEvidence(ctx, effect.Evidence{Key: row.Key, ReceiverReceiptID: "reconcile-unknown",
					AdapterID: row.AdapterID, Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256,
					DispatchEpoch: row.DispatchEpoch, Outcome: effect.Unknown})
				if err != nil {
					g.t.Errorf("could not publish unknown outcome: %v", err)
				}
			case effect.Succeeded:
				if onSuccess != nil {
					onSuccess(closed)
				}
			}
		},
	}
}

func (g *goldenPath) assertOutcome(p goldenPayment, outcome effect.OutcomeKnowledge, cancel effect.CancelDisposition, calls int) {
	g.t.Helper()
	row := g.row(p)
	dispatches, _, _ := g.receiver.transcript()
	if row.OutcomeKnowledge != outcome || row.CancelDisposition != cancel || row.DeliveryNo != int64(calls) ||
		g.receiver.actionCount() != 1 || len(dispatches) != calls {
		g.t.Fatalf("outcome=%s cancel=%s deliveries=%d receiver calls=%d actions=%d, want %s/%s/%d/%d/1",
			row.OutcomeKnowledge, row.CancelDisposition, row.DeliveryNo, len(dispatches), g.receiver.actionCount(), outcome, cancel, calls, calls)
	}
}

func (g *goldenPath) assertEvidence(p goldenPayment, receipt string, kind outbox.Kind, outcome v2.OutcomeKnowledge) uint64 {
	g.t.Helper()
	return g.assertEvidenceWithCancel(p, receipt, kind, outcome, v2.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED)
}

func (g *goldenPath) assertEvidenceWithCancel(p goldenPayment, receipt string, kind outbox.Kind, outcome v2.OutcomeKnowledge, want v2.CancelDisposition) uint64 {
	g.t.Helper()
	events, err := eventlog.ReadAll(g.ctx, g.stores.Log, g.sid, 0)
	goldenMust(g.t, err)
	var seq uint64
	for _, event := range events {
		fact := event.GetEffectEvidenceRecorded()
		if fact.GetReceiverReceiptId() == receipt {
			if seq != 0 || fact.EffectId != p.command.EffectID || fact.OutcomeKnowledge != outcome ||
				fact.CancelDisposition != want {
				g.t.Fatalf("incorrect effect evidence for receipt %s at seq %d", receipt, event.Seq)
			}
			seq = event.Seq
		}
	}
	if seq == 0 {
		g.t.Fatalf("missing evidence for receipt %s", receipt)
	}
	// 提交后立刻检查物理行。消费者还要等安全水位越过本次事务，两种保证分别断言。
	rows, err := g.stores.Outbox.List(g.ctx, goldenLine)
	goldenMust(g.t, err)
	rows = slices.DeleteFunc(rows, func(e outbox.Envelope) bool { return e.Kind != kind })
	if len(rows) != 1 || rows[0].SessionID != g.sid || rows[0].CallID != p.command.EffectID || rows[0].Seq != seq {
		g.t.Fatalf("wrong %s envelope at evidence seq %d, count=%d", kind, seq, len(rows))
	}
	req := outbox.Request{BusinessLine: goldenLine, Kinds: []outbox.Kind{kind}}
	page := outboxtest.Published(g.t, g.stores.Outbox, req, 1)
	if !slices.Equal(page.Events, rows) {
		g.t.Fatalf("published %s envelope differs from committed row at seq %d", kind, seq)
	}
	return seq
}

func (g *goldenPath) consumeWake() {
	g.t.Helper()
	lease, err := g.stores.Queue.Claim(g.ctx, "l1", time.Minute, workqueue.Pool{SessionID: g.sid})
	goldenMust(g.t, err)
	goldenMust(g.t, g.stores.Queue.Release(g.ctx, lease, true))
}

func (g *goldenPath) assertQueueEmpty() {
	g.t.Helper()
	has, err := g.stores.Queue.(workqueue.Inspector).Contains(g.ctx, g.sid)
	goldenMust(g.t, err)
	if has {
		g.t.Fatal("late evidence woke L1")
	}
}

func (g *goldenPath) deleteAndRejectLate(p goldenPayment) {
	g.t.Helper()
	goldenMust(g.t, g.svc.Delete(g.ctx, g.sid, "end_user", ""))
	j := g.core.Janitor("janitor", nil, nil, 0)
	did, err := j.Step(g.ctx)
	goldenMust(g.t, err)
	tomb, err := g.stores.Deletions.Get(g.ctx, g.sid)
	goldenMust(g.t, err)
	if !did || tomb.CompletedAt.IsZero() {
		g.t.Fatal("Janitor did not complete physical deletion")
	}
	check := func(want []outbox.Envelope) {
		g.t.Helper()
		events, err := eventlog.ReadAll(g.ctx, g.stores.Log, g.sid, 0)
		goldenMust(g.t, err)
		rows, err := g.stores.Outbox.List(g.ctx, goldenLine)
		goldenMust(g.t, err)
		hasEffect, err := g.stores.Effects.HasSession(g.ctx, g.sid)
		goldenMust(g.t, err)
		hasProposal, err := g.stores.ProposalReceipts.HasSession(g.ctx, g.sid)
		goldenMust(g.t, err)
		hasJanitor, err := g.stores.JanitorQueue.(workqueue.Inspector).Contains(g.ctx, g.sid)
		goldenMust(g.t, err)
		if len(events) != 0 || !slices.Equal(rows, want) || hasEffect || hasProposal || hasJanitor {
			g.t.Fatalf("deleted session retains events=%d outbox=%+v effects=%v proposals=%v janitor=%v",
				len(events), rows, hasEffect, hasProposal, hasJanitor)
		}
		g.assertQueueEmpty()
	}
	deleted := []outbox.Envelope{outbox.Deleted(goldenLine, g.sid, tomb.Reason, tomb.RequestID)}
	check(deleted)
	late := g.receiver.receipt(p.command.EffectID)
	late.ReceiverReceiptID = "late-after-delete"
	reject := func() {
		err := g.svc.RecordEffectEvidence(g.ctx, late)
		if !errors.Is(err, session.ErrGone) && !errors.Is(err, effect.ErrDeleted) {
			g.t.Fatalf("late receipt after physical deletion: %v", err)
		}
	}
	reject()
	_, err = g.svc.SubmitProposal(g.ctx, g.sid, p.proposal, nil)
	goldenError(g.t, err, session.ErrGone)
	check(deleted)
	// 删除通知按 Outbox 的独立保留期清除，随后连通知也不应被迟到回执重建。
	goldenMust(g.t, g.stores.Outbox.Maintain(g.ctx, g.clk, 10))
	g.clk.Advance(outbox.Retention)
	goldenMust(g.t, g.stores.Outbox.Maintain(g.ctx, g.clk, 10))
	check(nil)
	reject()
	check(nil)
}

func (g *goldenPath) rejectAtBothBoundaries(p goldenPayment, cmd effect.ApprovalInput, spec *v2.AdapterCapabilitySpec,
	proof effect.ApprovalProof, wantDispatchErr, wantReceiverErr error) {
	g.t.Helper()
	before := g.receiver.actionCount()
	calls, _, _ := g.receiver.transcript()
	rejected := p
	rejected.command, rejected.proof = cmd, proof
	goldenError(g.t, g.dispatch(g.ctx, rejected, nil), wantDispatchErr)
	after, _, _ := g.receiver.transcript()
	if len(after) != len(calls) || g.row(p).DispatchStage != effect.AwaitingApproval {
		g.t.Fatal("kernel dispatch accepted a rejected approval")
	}
	_, err := g.receiver.deliver(g.ctx, cmd, spec, proof, g.deadline, 1)
	goldenError(g.t, err, wantReceiverErr)
	if g.receiver.actionCount() != before {
		g.t.Fatal("rejected approval triggered an action")
	}
}

type goldenDelivery struct {
	effectID, proof string
}

type goldenReceiver struct {
	guard adaptercore.ProofGuard

	mu             sync.Mutex
	receiptDelayed bool
	actionCounter  int
	dispatchCalls  []goldenDelivery
	polls          []string
	cancels        []string
	settled        map[string]effect.Evidence
}

func (r *goldenReceiver) deliver(ctx context.Context, cmd effect.ApprovalInput, spec *v2.AdapterCapabilitySpec,
	proof effect.ApprovalProof, deadline time.Time, epoch int64) (*effect.Evidence, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dispatchCalls = append(r.dispatchCalls, goldenDelivery{cmd.EffectID, proof.Token})
	hash, err := jcs.ParamsSHA256(cmd.ParamsJSON)
	if err != nil {
		return nil, err
	}
	replay, err := r.guard.Authorize(ctx, &v2.DispatchRequest{EffectId: cmd.EffectID, CapabilityId: cmd.CapabilityID,
		CapabilityVersion: cmd.CapabilityVersion, ParamsSha256: hash, Deadline: timestamppb.New(deadline),
	}, proof.Token, spec, toAdapterCommand(cmd))
	if err != nil {
		return nil, err
	}
	prior, settled := r.settled[cmd.EffectID]
	if replay && !settled {
		return nil, errors.New("replayed approval had no matching receiver settlement")
	}
	if settled && spec.IdempotencyMode == v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY {
		if prior.Key != cmd.Key || prior.ParamsSHA256 != hash || prior.DispatchEpoch != epoch {
			return nil, errors.New("keyed delivery changed the settled command")
		}
		return &prior, nil
	}
	r.actionCounter++
	ev := effect.Evidence{Key: cmd.Key, DispatchEpoch: epoch, ReceiverReceiptID: "settled",
		AdapterID: cmd.Audience, Recipient: cmd.Recipient, ParamsSHA256: hash, Outcome: effect.Succeeded}
	r.settled[cmd.EffectID] = ev
	return &ev, nil
}

func (r *goldenReceiver) actionCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.actionCounter
}

func (r *goldenReceiver) receipt(id string) effect.Evidence {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.settled[id]
}

func (r *goldenReceiver) transcript() ([]goldenDelivery, []string, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.dispatchCalls), slices.Clone(r.polls), slices.Clone(r.cancels)
}

type goldenRecovery struct {
	receiver  *goldenReceiver
	spec      *v2.AdapterCapabilitySpec
	payment   goldenPayment
	holdRetry func(context.Context) error
}

func (a goldenRecovery) Dispatch(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
	if row.Key != a.payment.command.Key || row.ApprovalProofID != a.payment.proof.ID || row.DeliveryNo != 2 {
		return nil, errors.New("reconciliation dispatched without the original effect and approval")
	}
	ev, err := a.receiver.deliver(ctx, a.payment.command, a.spec, a.payment.proof, row.RetryDeadline(), row.DispatchEpoch)
	if err == nil && a.holdRetry != nil {
		err = a.holdRetry(ctx)
	}
	return ev, err
}

func (a goldenRecovery) Reconcile(_ context.Context, row effect.Effect) (*effect.Evidence, error) {
	r := a.receiver
	r.mu.Lock()
	defer r.mu.Unlock()
	r.polls = append(r.polls, row.EffectID)
	if a.spec.ReconcileMode != v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID {
		return nil, errors.New("receiver does not support polling")
	}
	if r.receiptDelayed {
		return nil, nil
	}
	ev, ok := r.settled[row.EffectID]
	if !ok {
		return nil, errors.New("no receiver settlement for this effect")
	}
	return &ev, nil
}

func (a goldenRecovery) Cancel(_ context.Context, row effect.Effect) (*effect.Evidence, error) {
	r := a.receiver
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cancels = append(r.cancels, row.EffectID)
	if a.spec.CancelMode != v2.CancelMode_CANCEL_MODE_REQUEST || r.settled[row.EffectID].Outcome != effect.Succeeded {
		return nil, errors.New("receiver cannot check cancellation of prior settlement")
	}
	return nil, nil // 结算先于取消请求，不能给出未执行证明。
}

func goldenWait(ctx context.Context, ready <-chan struct{}) error {
	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func goldenMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func goldenError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

type e2eProofVerifier struct{ *auth.KernelVerifier }

func (v e2eProofVerifier) VerifyApprovalProof(token, domain string, b adaptercore.ApprovalProofBinding) (adaptercore.TokenLifetime, error) {
	life, err := v.KernelVerifier.VerifyApprovalProof(token, domain, auth.ApprovalProofBinding{
		Audience:          b.Audience,
		EffectID:          b.EffectID,
		CapabilityVersion: b.CapabilityVersion,
		Resource:          b.Resource,
		ParamsSHA256:      b.ParamsSHA256,
		ProjectionSHA256:  b.ProjectionSHA256,
		Approver:          b.Approver,
		RevocationEpoch:   b.RevocationEpoch,
	})
	return adaptercore.TokenLifetime{JTI: life.JTI, IssuedAt: life.IssuedAt, ExpiresAt: life.ExpiresAt}, err
}

func toAdapterCommand(in effect.ApprovalInput) adaptercore.CommandInput {
	return adaptercore.CommandInput{
		SessionID:         in.SessionID,
		EffectID:          in.EffectID,
		Audience:          in.Audience,
		Domain:            in.Domain,
		CapabilityID:      in.CapabilityID,
		CapabilityVersion: in.CapabilityVersion,
		Recipient:         in.Recipient,
		Resource:          in.Resource,
		Approver:          in.Approver,
		RevocationEpoch:   in.RevocationEpoch,
		RequiresPrepare:   in.RequiresPrepare,
		ParamsJSON:        in.ParamsJSON,
		Projection:        in.Projection,
		Prepared:          in.Prepared,
	}
}
