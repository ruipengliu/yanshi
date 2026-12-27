package service_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/memoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

type executionWake struct {
	eventlog.WakingLog
	queue *memqueue.Queue
	count int
}

func (w *executionWake) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, seq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	w.count++
	return w.WakingLog.AppendAndEnqueue(ctx, scope, seq, wake, envelopes, events...)
}

func executionService(t *testing.T) (*service.Service, string, *executionWake) {
	t.Helper()
	ctx := context.Background()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("exec")
	sid, err := gen.Session("user")
	if err != nil {
		t.Fatal(err)
	}
	notifications := memoutbox.New()
	log := memlog.NewWithOutbox(notifications)
	queue := memqueue.New(clk)
	wake := &executionWake{WakingLog: log.Waking(queue), queue: queue}
	deletions := lifecycle.NewMemDeletionsWithOutbox(notifications)
	ledger, receipts, tx := effect.NewMemWithTx(clk, deletions)
	store := &session.Store{Log: log, IDs: gen, Clock: clk, Waking: wake, Outbox: notifications, Deletions: deletions}
	s := &service.Service{
		Store: store, Effects: ledger, ProposalReceipts: receipts, Deletions: deletions,
		EffectApproval: effect.Approval{Clock: clk, IDs: gen},
		// 复用内存事务的单会话限制与账本回滚。完整装配另验证日志及队列原子性。
		ExecutionTransaction: func(ctx context.Context, scope lifecycle.Scope, f func(context.Context, service.ExecutionStores) error) error {
			return tx.Run(ctx, scope.SessionID, func(ctx context.Context) error {
				return f(ctx, service.ExecutionStores{Store: store, Proposals: receipts, Effects: ledger})
			})
		},
	}
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st,
		&v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "biz", EndUser: "user", Target: &v2.TargetRef{TargetId: "t", Version: "1"}}}},
		&v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}},
	); err != nil {
		t.Fatal(err)
	}
	return s, sid, wake
}

func baseProposal() *v2.Proposal {
	return &v2.Proposal{
		ProposalId: "proposal", ExecId: "exec", ExecEpoch: 1, ConsumedSeq: 2,
		Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, NewExactSnapshot: []byte("private"),
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
	}
}

func TestExecutionProposalReplayAndDecide(t *testing.T) {
	ctx := context.Background()
	s, sid, _ := executionService(t)
	proposal := baseProposal()
	reply, err := s.SubmitProposal(ctx, sid, proposal, nil)
	if err != nil || reply.GetAcceptedSeq() != 3 || reply.GetStateRev() != 1 {
		t.Fatalf("submit = %v, %v", reply, err)
	}
	raw, err := protojson.Marshal(proposal)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := s.SubmitProposalJSON(ctx, sid, raw, nil)
	if err != nil || !proto.Equal(replay, reply) {
		t.Fatalf("replay = %v, %v", replay, err)
	}
	proposal.NewExactSnapshot = []byte("changed")
	if _, err := s.SubmitProposal(ctx, sid, proposal, nil); !errors.Is(err, service.ErrProposalConflict) {
		t.Fatalf("same ID with different digest = %v", err)
	}
	proposal.ProtoReflect().SetUnknown([]byte{0x80, 0x01, 0x01})
	if _, err := s.SubmitProposal(ctx, sid, proposal, nil); err == nil {
		t.Fatal("accepted an unknown protobuf field")
	}

	st, err := s.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if s.KernelKeys, err = auth.NewKernelKeyring(s.Store.Clock, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.KernelKeys.GenerateKey(auth.PurposeStepToken, "biz", "step"); err != nil {
		t.Fatal(err)
	}
	req, err := s.BuildDecideRequest(ctx, st, "exec")
	if err != nil || req.GetFactsThrough() != 3 || req.GetConsumedSeq() != 2 || string(req.GetExactSnapshot()) != "private" ||
		len(req.GetNewFacts()) != 1 || len(req.GetNewFacts()[0].GetProposalAccepted().GetExactSnapshot()) != 0 {
		t.Fatalf("decide = %v, %v", req, err)
	}
	if err := s.Store.Commit(ctx, st.Clone(), &v2.Event{Payload: &v2.Event_InteractionResponded{
		InteractionResponded: &v2.InteractionResponded{InteractionId: "i", ResponseId: "r"},
	}}); err != nil {
		t.Fatal(err)
	}
	// 已构造的请求保持原水位。提交新事实后，不得再向旧投影签发第二份请求或步令牌。
	if stale, err := s.BuildDecideRequest(ctx, st, "exec"); stale != nil || !errors.Is(err, service.ErrConflict) {
		t.Fatalf("stale request built=%t, err=%v", stale != nil, err)
	}
	fresh, err := s.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if updated, err := s.BuildDecideRequest(ctx, fresh, "exec"); err != nil || updated.GetFactsThrough() != 4 || len(updated.GetNewFacts()) != 2 || req.GetFactsThrough() != 3 || len(req.GetNewFacts()) != 1 {
		t.Fatalf("decision boundary changed: old=%d new=%d err=%v", req.GetFactsThrough(), updated.GetFactsThrough(), err)
	}
	binding := auth.StepTokenBinding{Audience: "model-gateway", ExecID: "exec", ExecEpoch: 1, SessionID: sid, BusinessLine: "biz", EndUser: "user"}
	if _, err := s.KernelKeys.VerifyStepToken(req.GetStepToken(), "biz", binding); err != nil {
		t.Fatal(err)
	}
	binding.ExecEpoch++
	if _, err := s.KernelKeys.VerifyStepToken(req.GetStepToken(), "biz", binding); err == nil {
		t.Fatal("step token accepted for a different epoch")
	}
	req.ExactSnapshot[0] = 'x'
	req.NewFacts[0].GetProposalAccepted().ExecId = "changed"
	if string(st.Executions.Get("exec").ExactSnapshot) != "private" {
		t.Fatal("request shares recovery state with projection")
	}
	facts, err := s.Store.Log.Read(ctx, sid, 2, 1)
	if err != nil || len(facts) != 1 || facts[0].GetProposalAccepted().GetExecId() != "exec" {
		t.Fatalf("request altered persisted fact: %v", err)
	}
}

func TestBuildDecideRequestOtherBusinessLineStepKey(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	st, err := s.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	s.KernelKeys, err = auth.NewKernelKeyring(s.Store.Clock, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.KernelKeys.GenerateKey(auth.PurposeStepToken, "other", "other-step"); err != nil {
		t.Fatal(err)
	}
	req, err := s.BuildDecideRequest(ctx, st, "exec")
	if err != nil || req == nil || req.GetStepToken() != "" {
		t.Errorf("无允许模型时应成功构建请求且不签发其他业务线的令牌: %v", err)
	}
	opts := service.DecideOptions{AllowedModels: []string{"openai/chat"}}
	if req, err := s.BuildDecideRequest(ctx, st, "exec", opts); req != nil || err == nil || !strings.Contains(err.Error(), "signing key") {
		t.Fatalf("允许调用模型但本业务线无签名密钥时应拒绝构建请求: %v", err)
	}
}

func TestExecutionProposalUpgradesBarriers(t *testing.T) {
	ctx := context.Background()
	s, sid, _ := executionService(t)
	st, err := s.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_InteractionResponded{
		InteractionResponded: &v2.InteractionResponded{InteractionId: "i", ResponseId: "r"},
	}}); err != nil {
		t.Fatal(err)
	}
	done := baseProposal()
	done.Control.Kind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
	if _, err := s.SubmitProposal(ctx, sid, done, nil); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("stale terminal control = %v", err)
	}
	p := baseProposal()
	p.Intents = []*v2.EffectIntent{{IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_OUTPUT}}
	result, err := s.SubmitProposal(ctx, sid, p, nil)
	if !errors.Is(err, service.ErrConflict) || result.GetFactsThrough() != 3 || len(result.GetNewFacts()) != 1 {
		t.Fatalf("stale effect = %v, %v", result, err)
	}
	p.Intents = nil
	if _, err := s.SubmitProposal(ctx, sid, p, nil); err != nil {
		t.Fatalf("pure state update rejected: %v", err)
	}
}

func TestExecutionDispatchAndEvidenceAfterClose(t *testing.T) {
	ctx := context.Background()
	s, sid, wake := executionService(t)
	tracer, recorder := tracing.NewRecorder()
	s.Tracer = tracer
	var err error
	s.KernelKeys, err = auth.NewKernelKeyring(s.Store.Clock, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.KernelKeys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval"); err != nil {
		t.Fatal(err)
	}
	s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{
			AdapterID: "adapter", RequiredParams: []string{"message"}, ReconcileUntil: s.Store.Clock.Now().Add(time.Hour),
			Capability: &v2.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "v1", CanonicalizerVersion: "jcs"},
		}, nil
	}
	p := baseProposal()
	params := []byte(`{"message":"ok"}`)
	hash, err := jcs.ParamsSHA256(params)
	if err != nil {
		t.Fatal(err)
	}
	projection := &v2.SafetyProjection{Recipient: "recipient", PayloadSha256: hash, Texts: []string{"ok"}}
	p.Intents = []*v2.EffectIntent{{
		IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "send", CapabilityVersion: "v1",
		Recipient: "recipient", Resource: "resource", ParamsJson: params, SafetyProjection: projection,
	}}
	reply, err := s.SubmitProposal(ctx, sid, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	id := reply.GetEffectIdsByIntent()["send"]
	if id == "" {
		t.Fatal("missing effect id")
	}
	key := effect.Key{SessionID: sid, EffectID: id}
	if err := s.RecordEffectEvidence(ctx, effect.Evidence{Key: key}); !errors.Is(err, effect.ErrTransition) {
		t.Fatalf("undispatched evidence = %v", err)
	}

	var evidence effect.Evidence
	beforeWake := wake.count
	command := effect.ApprovalInput{
		ApprovalTarget: effect.ApprovalTarget{Key: key, Audience: "adapter", Domain: "biz", Approver: "user",
			CapabilityID: "send", CapabilityVersion: "v1", Recipient: "recipient", Resource: "resource"},
		ParamsJSON: params, Projection: projection,
	}
	adapter := service.EffectDispatchAdapter{
		ID: "adapter", Command: command,
		Dispatch: func(ctx context.Context, sent effect.Effect, command effect.ApprovalInput, proof effect.ApprovalProof) (*effect.Evidence, error) {
			st, err := s.Store.Load(ctx, sid)
			if err != nil || !st.EffectStates.Get(id).Dispatched || sent.DispatchStage != effect.DispatchStarted || sent.DeliveryNo != 1 {
				t.Fatalf("dispatch state is not recorded: %+v, %v", sent, err)
			}
			if _, err := s.EffectApproval.VerifyExecution(ctx, s.KernelKeys, proof.Token, command); err != nil || proof.ID != sent.ApprovalProofID {
				t.Fatalf("dispatch proof is not bound to the command: %v", err)
			}
			if err := s.Store.Commit(ctx, st,
				&v2.Event{Payload: &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: "exec", By: "user"}}},
				&v2.Event{Payload: &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{By: "user"}}},
			); err != nil {
				t.Fatal(err)
			}
			evidence = effect.Evidence{Key: key, ReceiverReceiptID: "receipt", Recipient: sent.Recipient, AdapterID: sent.AdapterID,
				ParamsSHA256: sent.ParamsSHA256, DispatchEpoch: sent.DispatchEpoch, Outcome: effect.Succeeded}
			return &evidence, nil
		},
	}
	if err := s.DispatchEffect(ctx, sid, id, adapter, effect.ApprovalProof{}); !errors.Is(err, auth.ErrInvalidKernelToken) {
		t.Fatalf("unapproved dispatch = %v", err)
	}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	command.RevocationEpoch = row.AuthorizationEpoch
	adapter.Command = command
	proof, err := s.EffectApproval.Sign(ctx, s.KernelKeys, command, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DispatchEffect(ctx, sid, id, adapter, proof); err != nil {
		t.Fatal(err)
	}
	// 强制从结算后的快照重启。重复回执必须回查原提案，不能重建审批或产生第二份事实。
	settled, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	s.Store.Snapshots = session.NewMemSnapshots()
	snap := settled.Snapshot()
	if len(snap.GetEffectDisclosures()[id]) > 0 {
		t.Fatal("settled disclosure retained")
	}
	if err := s.Store.Snapshots.Put(ctx, snap); err != nil {
		t.Fatal(err)
	}
	originalLog := s.Store.Log
	reads := 0
	s.Store.Log = conversationLog{Log: originalLog, after: p.ConsumedSeq, rewrite: func(page []*v2.Event) []*v2.Event {
		reads++
		if len(page) != 1 || page[0].GetProposalAccepted().GetProposalId() != p.ProposalId {
			t.Fatal("unexpected disclosure page")
		}
		if reads == 1 {
			return nil
		}
		return page
	}}
	if err := s.RecordEffectEvidence(ctx, evidence); err == nil {
		t.Fatal("missing proposal was accepted")
	}
	if err := s.RecordEffectEvidence(ctx, evidence); err != nil {
		t.Fatal(err)
	}
	if reads != 2 {
		t.Fatalf("expected two disclosure checks, got %d", reads)
	}
	s.Store.Log = originalLog
	seen := map[string]bool{}
	for _, record := range recorder.Records() {
		attrs := map[string]slog.Value{}
		record.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value; return true })
		if attrs[tracing.FieldOutcome].String() != "ok" {
			continue
		}
		name := attrs[tracing.FieldName].String()
		seen[name] = true
		wantEpoch := uint64(1)
		if name == "effect.reconcile" {
			wantEpoch = 2
		}
		if attrs[tracing.FieldBizVersion].String() != "v1" || attrs[tracing.FieldExecEpoch].Kind() != slog.KindUint64 ||
			attrs[tracing.FieldExecEpoch].Uint64() != wantEpoch ||
			attrs[tracing.FieldEffectID].String() != id || attrs[tracing.FieldTraceID].String() != tracing.TraceID("exec") {
			t.Errorf("missing causal fields on %s: %v", name, attrs)
		}
	}
	for _, name := range []string{"proposal.commit", "effect.dispatch", "effect.reconcile"} {
		if !seen[name] {
			t.Errorf("successful %s span missing", name)
		}
	}
	if wake.count != beforeWake {
		t.Fatal("late evidence woke the session")
	}
	envelopes, err := s.Store.Outbox.List(ctx, "biz")
	if err != nil || len(envelopes) != 3 || envelopes[0].Kind != outbox.ApprovalRequested || envelopes[0].CallID != id || envelopes[1].Kind != outbox.SessionClosed || envelopes[2].Kind != outbox.EffectReconciledAfterClose || envelopes[2].CallID != id {
		t.Fatalf("outbox = %+v, %v", envelopes, err)
	}
	if err := s.Delete(ctx, sid, "erasure", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Effects.DeleteSession(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if err := s.Store.Log.Delete(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordEffectEvidence(ctx, evidence); !errors.Is(err, session.ErrGone) {
		t.Fatalf("late evidence after tombstone = %v", err)
	}
	if _, err := s.Effects.Get(ctx, key); !errors.Is(err, effect.ErrNotFound) {
		t.Fatalf("late evidence recreated the ledger: %v", err)
	}
}

func TestExecutionMissingTransactionFailsClosed(t *testing.T) {
	s, sid, _ := executionService(t)
	s.ExecutionTransaction = nil
	if _, err := s.SubmitProposal(context.Background(), sid, baseProposal(), nil); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Fatalf("submit without transaction = %v", err)
	}
}

type conflictingExecutionWaking struct{ eventlog.WakingLog }

func (conflictingExecutionWaking) AppendAndEnqueue(context.Context, lifecycle.Scope, uint64, workqueue.Wake, []outbox.Envelope, ...*v2.Event) (uint64, error) {
	return 0, eventlog.ErrConflict
}

func TestExecutionProposalRetriesFromNewTransaction(t *testing.T) {
	ctx := context.Background()
	s, sid, _ := executionService(t)
	provisional, provisionalID, _ := executionService(t)
	if provisionalID != sid {
		t.Fatal("fixture has inconsistent IDs")
	}
	provisional.Store.Waking = conflictingExecutionWaking{provisional.Store.Waking}
	do := s.ExecutionTransaction
	calls := 0
	s.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, f func(context.Context, service.ExecutionStores) error) error {
		calls++
		if calls > 1 {
			return do(ctx, scope, f)
		}
		err := provisional.ExecutionTransaction(ctx, scope, f)
		if err == nil {
			t.Fatal("provisional append did not conflict")
		}
		st, loadErr := s.Store.Load(ctx, scope.SessionID)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		if loadErr = s.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{
			ExecutionStarted: &v2.ExecutionStarted{ExecId: "exec", ExecEpoch: 2, BizVersion: "v1"},
		}}); loadErr != nil {
			t.Fatal(loadErr)
		}
		return err
	}

	p := baseProposal()
	if _, err := s.SubmitProposal(ctx, sid, p, nil); !errors.Is(err, service.ErrConflict) || calls != 2 {
		t.Fatalf("stale proposal retried %d transactions, got %v", calls, err)
	}
	p.ExecEpoch = 2
	reply, err := s.SubmitProposal(ctx, sid, p, nil)
	if err != nil || reply.GetAcceptedSeq() != 4 {
		t.Fatalf("provisional receipt escaped aborted transaction: %v, %v", reply, err)
	}
}

func TestDisclosureEffectIntentsAndRevokedDispatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind v2.EffectKind
		exit policy.ExitKind
	}{
		{"output", v2.EffectKind_EFFECT_KIND_OUTPUT, policy.ExitReplyArtifact},
		{"interaction", v2.EffectKind_EFFECT_KIND_INTERACTION, policy.ExitInteractionCard},
		{"adapter", v2.EffectKind_EFFECT_KIND_CAPABILITY, policy.ExitCapabilityAdapter},
		{"a2a", v2.EffectKind_EFFECT_KIND_CAPABILITY, policy.ExitThirdPartyA2A},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			s, sid, _ := executionService(t)
			cs, revoked := consent.NewMem(), revocation.NewMem()
			s.Policy = &policy.Evaluator{Clock: s.Store.Clock, Consents: cs, Revocations: revocation.Checker{Store: revoked}}
			s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
				return service.EffectPolicy{ExitKind: tc.exit, AdapterID: "adapter", AllowWithoutApproval: true, RequiredParams: []string{"message"},
					Capability: &v2.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "1", CanonicalizerVersion: "jcs",
						AllowedDataLabels: []string{"consent:health"}},
					ReconcileUntil: s.Store.Clock.Now().Add(time.Hour)}, nil
			}
			p := baseProposal()
			params := []byte(`{"message":"ok"}`)
			hash, err := jcs.ParamsSHA256(params)
			if err != nil {
				t.Fatal(err)
			}
			projection := &v2.SafetyProjection{Recipient: "destination", PayloadSha256: hash}
			p.Intents = []*v2.EffectIntent{{IntentId: "send", Kind: tc.kind, CapabilityId: "send", CapabilityVersion: "1",
				Recipient: "destination", Resource: "resource", ParamsJson: params, SafetyProjection: projection,
				DataLabels: []string{"consent:health"}}}
			if _, err := s.SubmitProposal(ctx, sid, p, nil); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("accepted without consent: %v", err)
			}
			if err := cs.Put(ctx, "biz", "user", consent.Kind("health"), s.Store.Clock.Now()); err != nil {
				t.Fatal(err)
			}
			result, err := s.SubmitProposal(ctx, sid, p, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := cs.Delete(ctx, "biz", "user", consent.Kind("health")); err != nil {
				t.Fatal(err)
			}
			id := result.GetEffectIdsByIntent()["send"]
			sent := false
			adapter := service.EffectDispatchAdapter{ID: "adapter",
				Command: effect.ApprovalInput{ParamsJSON: params, Projection: projection},
				Dispatch: func(context.Context, effect.Effect, effect.ApprovalInput, effect.ApprovalProof) (*effect.Evidence, error) {
					sent = true
					return nil, nil
				}}
			if err := s.DispatchEffect(ctx, sid, id, adapter, effect.ApprovalProof{}); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("dispatch after immediate withdrawal: %v", err)
			}
			st, err := s.Load(ctx, sid)
			if err != nil || st.EffectStates.Get(id).Dispatched || sent {
				t.Fatalf("denied dispatch recorded as sent: %v", err)
			}
			if err := cs.Put(ctx, "biz", "user", consent.Kind("health"), s.Store.Clock.Now()); err != nil {
				t.Fatal(err)
			}
			err = s.DispatchEffect(ctx, sid, id, adapter, effect.ApprovalProof{})
			if tc.exit == policy.ExitThirdPartyA2A {
				if !errors.Is(err, policy.ErrDenied) || sent {
					t.Fatalf("A2A dispatched without its own approval: %v", err)
				}
			} else if err != nil || !sent {
				t.Fatalf("authorized dispatch did not reach adapter: %v", err)
			}
		})
	}
}

func TestProposalCannotDropActiveLabels(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Store.Commit(ctx, st, &v2.Event{
		Envelope: &v2.EventEnvelope{Provenance: v2.Provenance_PROVENANCE_OTHER_PARTY, DataLabels: []string{"sensitivity:private"}},
		Payload:  &v2.Event_InteractionResponded{InteractionResponded: &v2.InteractionResponded{InteractionId: "i", ResponseId: "r"}},
	}); err != nil {
		t.Fatal(err)
	}
	req, err := s.BuildDecideRequest(ctx, st, "exec")
	if err != nil || !slices.Equal(req.GetActiveDataLabels(), []string{policy.NoThirdPartyA2A, "sensitivity:private", policy.UntrustedExternal}) {
		t.Fatalf("active labels: %v, %v", req.GetActiveDataLabels(), err)
	}
	s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{AdapterID: "adapter",
			Capability: &v2.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "1", CanonicalizerVersion: "jcs"}}, nil
	}
	p := baseProposal()
	p.ConsumedSeq = st.Seq
	p.Intents = []*v2.EffectIntent{{IntentId: "out", Kind: v2.EffectKind_EFFECT_KIND_OUTPUT, Recipient: "remote"}}
	if _, err := s.SubmitProposal(ctx, sid, p, nil); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("accepted omitted labels: %v", err)
	}
}

func TestA2ADispatchWithoutPersistedDisclosureIsDenied(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	key, err := effect.NewKey(s.Store.IDs, sid)
	requireInteractionError(t, err, nil)
	hash, err := jcs.ParamsSHA256([]byte(`{}`))
	requireInteractionError(t, err, nil)
	_, err = s.Effects.Create(ctx, effect.Effect{Key: key, ExecID: "exec", AdapterID: effect.ThirdPartyA2AAdapterID,
		CapabilityID: "send", CapabilityVersion: "1", Recipient: "peer", Resource: "test", DispatchStage: effect.Ready,
		ParamsSHA256: hash, ProjectionSHA256: hash, ReconcileUntil: s.Store.Clock.Now().Add(time.Minute)})
	requireInteractionError(t, err, nil)
	requireInteractionError(t, s.AuthorizeEffectRetry(ctx, key), policy.ErrDenied)
	called := false
	adapter := service.EffectDispatchAdapter{ID: effect.ThirdPartyA2AAdapterID,
		Dispatch: func(context.Context, effect.Effect, effect.ApprovalInput, effect.ApprovalProof) (*effect.Evidence, error) {
			called = true
			return nil, nil
		}}
	requireInteractionError(t, s.DispatchEffect(ctx, sid, key.EffectID, adapter, effect.ApprovalProof{}), policy.ErrDenied)
	if called {
		t.Fatal("A2A reached the adapter without an L0 disclosure binding")
	}
}

func TestExecutionControlSubmissionAndTerminalReplay(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	clk := s.Store.Clock.(*clock.Fake)
	wait := baseProposal()
	wait.Control = &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER}
	if _, err := s.SubmitProposal(ctx, sid, wait, nil); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("missing resume_at: %v", err)
	}
	wait.Control.ResumeAt = timestamppb.New(clk.Now().Add(time.Minute))
	first, err := s.SubmitProposal(ctx, sid, wait, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.BuildDecideRequest(ctx, st, "exec"); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("early decision = %v", err)
	}
	next := baseProposal()
	next.ProposalId, next.ExpectedStateRev, next.ConsumedSeq = "finish", first.GetStateRev(), st.Seq
	next.Control = &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, FailureCode: "business_error"}
	if _, err := s.SubmitProposal(ctx, sid, next, nil); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("early continuation = %v", err)
	}
	clk.Advance(time.Minute)
	req, err := s.BuildDecideRequest(ctx, st, "exec")
	if err != nil {
		t.Fatal(err)
	}
	fact := req.GetNewFacts()[0].GetProposalAccepted()
	if fact.GetControlKind() != v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER ||
		!proto.Equal(fact.GetResumeAt(), wait.GetControl().GetResumeAt()) || len(fact.GetExactSnapshot()) != 0 {
		t.Fatalf("unexpected public control fact: %v", fact)
	}
	terminal, err := s.SubmitProposal(ctx, sid, next, nil)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := s.SubmitProposal(ctx, sid, next, nil)
	if err != nil || !proto.Equal(terminal, replayed) {
		t.Fatalf("terminal replay = %v, %v", replayed, err)
	}
	st, err = s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	exec := st.Executions.Get("exec")
	if exec.Active || exec.Status != session.ExecutionFailed || exec.FailureCode != "business_error" {
		t.Fatalf("terminal execution = %+v", exec)
	}
	if _, err := s.BuildDecideRequest(ctx, st, "exec"); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("terminal decision = %v", err)
	}
	next.ProposalId, next.ExpectedStateRev, next.ConsumedSeq = "revival", terminal.GetStateRev(), st.Seq
	if _, err := s.SubmitProposal(ctx, sid, next, nil); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("terminal submit = %v", err)
	}
}

func TestWaitEffectsResolveIntentIDs(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{
			AdapterID: "adapter", ReconcileUntil: s.Store.Clock.Now().Add(time.Hour), Capability: &v2.AdapterCapabilitySpec{
				CapabilityId: "lookup", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
			},
		}, nil
	}
	p := baseProposal()
	params := []byte("{}")
	hash, err := jcs.ParamsSHA256(params)
	if err != nil {
		t.Fatal(err)
	}
	p.Intents = []*v2.EffectIntent{{IntentId: "lookup-1", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId: "lookup", CapabilityVersion: "v1", ParamsJson: params, Recipient: "receiver", Resource: "resource",
		SafetyProjection: &v2.SafetyProjection{Recipient: "receiver", PayloadSha256: hash}}}
	p.Control = &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, EffectIds: []string{"wrong"}}
	if _, err := s.SubmitProposal(ctx, sid, p, nil); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("unknown effect = %v", err)
	}
	p.Control.EffectIds = []string{"lookup-1", "lookup-1"}
	out, err := s.SubmitProposal(ctx, sid, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if got := st.Executions.Get("exec").WaitEffectIDs; !slices.Equal(got, []string{out.GetEffectIdsByIntent()["lookup-1"]}) || got[0] == "" {
		t.Fatalf("waited effects = %v, receipt = %v", got, out)
	}
}

func TestProposalWakeFollowsControlAndNewEffects(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kind   v2.ExecutionControlKind
		intent bool
		wake   bool
	}{
		{"continue", v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE, false, true},
		{"timer", v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER, false, true},
		{"done", v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE, false, false},
		{"fail", v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, false, false},
		{"wait-existing", v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, false, false},
		{"wait-new", v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, true, true},
		{"done-with-intent", v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, sid, wake := executionService(t)
			p := baseProposal()
			p.Control.Kind = tc.kind
			if tc.kind == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER {
				p.Control.ResumeAt = timestamppb.New(s.Store.Clock.Now().Add(time.Minute))
			}
			if tc.name == "wait-existing" {
				st, err := s.Load(t.Context(), sid)
				if err != nil {
					t.Fatal(err)
				}
				if err := s.Store.Commit(t.Context(), st, &v2.Event{Payload: &v2.Event_EffectDispatched{
					EffectDispatched: &v2.EffectDispatched{EffectId: "existing", AdapterId: "adapter", CapabilityVersion: "v1"},
				}}); err != nil {
					t.Fatal(err)
				}
				p.ConsumedSeq = st.Seq
				p.Control.EffectIds = []string{"existing"}
			}
			if tc.intent {
				s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
					return service.EffectPolicy{
						AdapterID: "adapter", ReconcileUntil: s.Store.Clock.Now().Add(time.Hour),
						Capability: &v2.AdapterCapabilitySpec{CapabilityId: "lookup", CapabilityVersion: "v1", CanonicalizerVersion: "jcs"},
					}, nil
				}
				params := []byte("{}")
				hash, err := jcs.ParamsSHA256(params)
				if err != nil {
					t.Fatal(err)
				}
				p.Intents = []*v2.EffectIntent{{IntentId: "lookup", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY,
					CapabilityId: "lookup", CapabilityVersion: "v1", ParamsJson: params, Recipient: "recipient", Resource: "resource",
					SafetyProjection: &v2.SafetyProjection{Recipient: "recipient", PayloadSha256: hash}}}
			}
			out, err := s.SubmitProposal(t.Context(), sid, p, nil)
			if err != nil || out.GetStatus() != v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
				t.Fatalf("submit = %v, %v", out, err)
			}
			wantCount := 0
			if tc.wake {
				wantCount = 1
			}
			if wake.count != wantCount || wake.queue.Has(sid) != tc.wake {
				t.Fatalf("wake count = %d, queued = %v, want %d and %v", wake.count, wake.queue.Has(sid), wantCount, tc.wake)
			}
			if _, err := s.SubmitProposal(t.Context(), sid, p, nil); err != nil || wake.count != wantCount {
				t.Fatalf("replay: wake count = %d, error = %v", wake.count, err)
			}
		})
	}
}

func TestAuthorizeExecutionModelRequiresStoreClock(t *testing.T) {
	for _, store := range []*session.Store{nil, {}} {
		s := &service.Service{Store: store}
		if _, _, _, err := s.AuthorizeExecutionModel(t.Context(), ""); !errors.Is(err, service.ErrExecutionConfiguration) {
			t.Fatalf("authorization without store clock: %v", err)
		}
	}
}

func submitInteractionEffect(t *testing.T, s *service.Service, sid, recipient string, kind v2.EffectKind, charges map[string]int64) (service.InteractionOpenRequest, service.InteractionResponse) {
	t.Helper()
	ctx := t.Context()
	s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{
			AdapterID: "device", ReconcileUntil: s.Store.Clock.Now().Add(time.Hour), AllowWithoutApproval: true,
			LocalDestination: true, BudgetCharges: charges, Capability: &v2.AdapterCapabilitySpec{
				CapabilityId: "confirm", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
			},
		}, nil
	}
	p := baseProposal()
	digest, err := jcs.ParamsSHA256([]byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	p.Intents = []*v2.EffectIntent{{IntentId: "confirm", Kind: kind,
		Recipient: recipient, Resource: "review", ParamsJson: []byte("{}"),
		SafetyProjection: &v2.SafetyProjection{Recipient: recipient, PayloadSha256: digest}}}
	if kind == v2.EffectKind_EFFECT_KIND_CAPABILITY {
		p.Intents[0].CapabilityId, p.Intents[0].CapabilityVersion = "confirm", "v1"
	}
	p.Control.Kind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
	reply, err := s.SubmitProposal(ctx, sid, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	id := reply.GetEffectIdsByIntent()["confirm"]
	in := service.InteractionOpenRequest{
		EffectID: id, Version: 1, Kind: "review", ResponderScope: []string{recipient},
		Deadline: s.Store.Clock.Now().Add(time.Minute),
	}
	resp := service.InteractionResponse{
		EffectID: id, ResponseID: "device-answer", Responder: "user/phone",
		Version: 1, ResponseSHA256: digest, DataLabels: []string{"sensitivity:claim", "sensitivity:claim"},
	}
	return in, resp
}

func TestInteractionLifecycle(t *testing.T) {
	ctx := t.Context()
	s, sid, wake := executionService(t)
	tracer, recorder := tracing.NewRecorder()
	s.Tracer = tracer
	in, resp := submitInteractionEffect(t, s, sid, "user", v2.EffectKind_EFFECT_KIND_INTERACTION, nil)
	id := in.EffectID
	if err := s.RespondInteraction(ctx, sid, resp); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("answer before open = %v", err)
	}
	if err := s.OpenInteraction(ctx, sid, in); err != nil {
		t.Fatal(err)
	}
	if err := s.OpenInteraction(ctx, sid, in); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("second open = %v", err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if ready, _ := st.Executions.Get("exec").ReadyToResume(st, s.Store.Clock.Now()); ready || !st.EffectStates.Get(id).Dispatched {
		t.Fatal("opening did not leave a dispatched effect waiting")
	}
	outsider := resp
	outsider.Responder = "user2/phone"
	if err := s.RespondInteraction(ctx, sid, outsider); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("unauthorized answer = %v", err)
	}
	stale := resp
	stale.Version++
	if err := s.RespondInteraction(ctx, sid, stale); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("stale answer version = %v", err)
	}
	wakes := wake.count
	if err := s.RespondInteraction(ctx, sid, resp); err != nil {
		t.Fatal(err)
	}
	if err := s.RespondInteraction(ctx, sid, resp); err != nil {
		t.Fatalf("replay = %v", err)
	}
	loser := resp
	loser.Responder, loser.ResponseID = "user/tablet", "other-answer"
	if err := s.RespondInteraction(ctx, sid, loser); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("second device = %v", err)
	}
	loser = resp
	loser.ResponseSHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
	if err := s.RespondInteraction(ctx, sid, loser); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("contradictory response ID = %v", err)
	}
	after, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if ready, _ := after.Executions.Get("exec").ReadyToResume(after, s.Store.Clock.Now()); !ready || wake.count != wakes+1 || after.Seq != st.Seq+2 {
		t.Fatalf("response did not resume exactly once: seq=%d wakes=%d ready=%v", after.Seq, wake.count, ready)
	}
	events, err := s.Store.Log.Read(ctx, sid, st.Seq, 2)
	if err != nil || len(events) != 2 {
		t.Fatalf("response events: %d, %v", len(events), err)
	}
	answer, evidence := events[0].GetInteractionResponded(), events[1].GetEffectEvidenceRecorded()
	if answer.GetResponseId() != resp.ResponseID || evidence.GetFactId() != resp.ResponseID ||
		!slices.Equal(events[0].GetEnvelope().GetDataLabels(), []string{"sensitivity:claim"}) {
		t.Fatalf("response and effect evidence disagree: %v, %v", answer, evidence)
	}
	seen := map[string]bool{}
	for _, record := range recorder.Records() {
		attrs := map[string]slog.Value{}
		record.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value; return true })
		name := attrs[tracing.FieldName].String()
		if attrs[tracing.FieldOutcome].String() != "ok" || (name != "interaction.open" && name != "interaction.respond") {
			continue
		}
		seen[name] = true
		if attrs[tracing.FieldBizVersion].String() != "v1" || attrs[tracing.FieldExecEpoch].Kind() != slog.KindUint64 ||
			attrs[tracing.FieldExecEpoch].Uint64() != 1 || attrs[tracing.FieldEffectID].String() != id {
			t.Errorf("interaction causal fields = %v", attrs)
		}
	}
	if !seen["interaction.open"] || !seen["interaction.respond"] {
		t.Fatal("missing successful interaction spans")
	}

}

func TestInteractionResponseUsesVerifiedConsentOrigin(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	in, resp := submitInteractionEffect(t, s, sid, "user", v2.EffectKind_EFFECT_KIND_INTERACTION, nil)
	resp.DataLabels = []string{"consent:health", "origin:bl:foreign"}
	if err := s.OpenInteraction(ctx, sid, in); err != nil {
		t.Fatal(err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RespondInteraction(ctx, sid, resp); err != nil {
		t.Fatal(err)
	}
	if err := s.RespondInteraction(ctx, sid, resp); err != nil {
		t.Fatalf("重放响应失败 %v", err)
	}
	events, err := s.Store.Log.Read(ctx, sid, st.Seq, 2)
	if err != nil || len(events) != 2 || events[0].GetInteractionResponded() == nil {
		t.Fatalf("响应事件 %v，%v", events, err)
	}
	envelope := events[0].GetEnvelope()
	taint := session.TaintFromEnvelope(envelope)
	if !slices.ContainsFunc(envelope.GetMandatory(), func(c *v2.MandatoryConstraint) bool { return c.GetVersion() == 2 }) ||
		!slices.Equal(taint.ConsentOrigins, []policy.ConsentOrigin{{Kind: consent.Kind("health"), BusinessLine: "biz"}}) {
		t.Fatalf("响应未写入已验证的 v2 来源 %v，%+v", envelope, taint)
	}
	cs := consent.NewMem()
	evaluator := &policy.Evaluator{Clock: s.Store.Clock, Consents: cs, Revocations: revocation.Checker{Store: revocation.NewMem()}}
	if err := cs.Put(ctx, "foreign", "user", consent.Kind("health"), s.Store.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "biz", EndUser: "user", Destination: "user",
		AllowedLabels: taint.Labels, TaintContext: taint}
	if _, err := evaluator.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("自报业务线的同意放行了响应 %v", err)
	}
	if err := cs.Put(ctx, "biz", "user", consent.Kind("health"), s.Store.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	if decision, err := evaluator.AuthorizeDisclosure(ctx, req); err != nil || decision.Decision != policy.Allow {
		t.Fatalf("真实业务线同意后拒绝响应 %v，%v", decision, err)
	}
}

type unavailableInteractionBudget struct {
	usage.BudgetStore
	unavailable bool
}

func (s *unavailableInteractionBudget) Settle(ctx context.Context, key usage.BudgetReservationKey, amount int64, at time.Time) (usage.BudgetReservation, error) {
	if s.unavailable {
		return usage.BudgetReservation{}, shard.Unavailable(1)
	}
	return s.BudgetStore.Settle(ctx, key, amount, at)
}

func TestInteractionBudgetRecovery(t *testing.T) {
	for _, fault := range []string{"budget_shard_unavailable", "commit_reply_lost"} {
		t.Run(fault, func(t *testing.T) {
			ctx := t.Context()
			s, sid, wake := executionService(t)
			store := &unavailableInteractionBudget{BudgetStore: usage.NewMemBudgets()}
			s.Budgets = store
			const (
				dimension = "claims"
				limit     = 10
				charge    = 3
			)
			if err := store.InitBudget(ctx, "biz", "user", "exec", sid, map[string]int64{dimension: limit}, s.Store.Clock.Now()); err != nil {
				t.Fatal(err)
			}
			in, resp := submitInteractionEffect(t, s, sid, "user", v2.EffectKind_EFFECT_KIND_INTERACTION, map[string]int64{dimension: charge})
			if err := s.OpenInteraction(ctx, sid, in); err != nil {
				t.Fatal(err)
			}
			key := usage.BudgetReservationKey{BudgetKey: usage.BudgetKey{BusinessLine: "biz", EndUser: "user", RootExecID: "exec"},
				EffectID: in.EffectID, Dimension: dimension}
			checkBudget := func(want usage.ReservationState, reserved, consumed int64) {
				t.Helper()
				r, err := store.GetReservation(ctx, key)
				if err != nil || r.State != want || r.ReservedAmount != charge || r.SettledAmount != consumed {
					t.Fatalf("reservation = %+v, %v", r, err)
				}
				b, err := store.GetBudget(ctx, "biz", "user", "exec")
				if err != nil || b.Limits[dimension] != limit || b.Reserved[dimension] != reserved || b.Consumed[dimension] != consumed {
					t.Fatalf("budget = %+v, %v", b, err)
				}
			}
			checkBudget(usage.BudgetReserved, charge, 0)

			tx := s.ExecutionTransaction
			var wantErr error
			if fault == "budget_shard_unavailable" {
				store.unavailable = true
				wantErr = shard.ErrUnavailable
			} else {
				wantErr = errors.New("commit reply lost")
				s.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, run func(context.Context, service.ExecutionStores) error) error {
					if err := tx(ctx, scope, run); err != nil {
						return err
					}
					return wantErr
				}
			}
			wakes := wake.count
			if err := s.RespondInteraction(ctx, sid, resp); !errors.Is(err, wantErr) {
				t.Fatalf("first response = %v, want %v", err, wantErr)
			}
			s.ExecutionTransaction, store.unavailable = tx, false
			row, err := s.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: in.EffectID})
			if err != nil || row.OutcomeKnowledge != effect.Succeeded {
				t.Fatalf("durable effect = %v, %v", row.OutcomeKnowledge, err)
			}
			if fault == "budget_shard_unavailable" {
				checkBudget(usage.BudgetReserved, charge, 0)
				conflict := resp
				conflict.ResponseID = "conflicting-response"
				requireInteractionError(t, s.RespondInteraction(ctx, sid, conflict), service.ErrConflict)
				checkBudget(usage.BudgetReserved, charge, 0)
			} else {
				checkBudget(usage.BudgetSettled, 0, charge)
			}
			for range 2 {
				if err := s.RespondInteraction(ctx, sid, resp); err != nil {
					t.Fatal(err)
				}
				checkBudget(usage.BudgetSettled, 0, charge)
			}
			if wake.count != wakes+1 {
				t.Fatalf("response woke execution %d times", wake.count-wakes)
			}
		})
	}
}

func TestInteractionReplayAfterTakeover(t *testing.T) {
	for _, responder := range []string{"user/phone", "external-device"} {
		t.Run(responder, func(t *testing.T) {
			ctx := t.Context()
			s, sid, wake := executionService(t)
			recipient := "user"
			if responder == "external-device" {
				recipient = responder
			}
			in, resp := submitInteractionEffect(t, s, sid, recipient, v2.EffectKind_EFFECT_KIND_INTERACTION, nil)
			resp.Responder = responder
			resp.DataLabels = []string{"sensitivity:claim", "origin:bl:biz", "sensitivity:claim"}
			if err := s.OpenInteraction(ctx, sid, in); err != nil {
				t.Fatal(err)
			}
			if err := s.RespondInteraction(ctx, sid, resp); err != nil {
				t.Fatal(err)
			}
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{
				ExecId: "exec", ExecEpoch: 2, BizVersion: "v1",
			}}}); err != nil {
				t.Fatal(err)
			}
			wakes := wake.count
			resp.DataLabels = []string{"origin:bl:biz", "sensitivity:claim"}
			if err := s.RespondInteraction(ctx, sid, resp); err != nil {
				t.Fatalf("replay after takeover = %v", err)
			}
			changed := resp
			changed.Provenance = v2.Provenance_PROVENANCE_MODEL_RELAY
			if err := s.RespondInteraction(ctx, sid, changed); !errors.Is(err, service.ErrConflict) {
				t.Fatalf("replay with altered provenance = %v", err)
			}
			changed = resp
			changed.DataLabels = nil
			if err := s.RespondInteraction(ctx, sid, changed); !errors.Is(err, service.ErrConflict) {
				t.Fatalf("replay with altered labels = %v", err)
			}
			after, err := s.Load(ctx, sid)
			if err != nil || wake.count != wakes || after.Seq != st.Seq {
				t.Fatalf("replay appended events or woke execution: %v", err)
			}
		})
	}
}

func TestInteractionLifecycleBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		before    string
		after     string
		kind      v2.EffectKind
		openError error
		want      error
	}{
		{name: "cancel_before_open", before: "cancel", openError: service.ErrConflict, want: service.ErrConflict},
		{name: "cancel_after_open", after: "cancel", want: service.ErrConflict},
		{name: "closed_before_open", before: "close", openError: service.ErrConflict, want: service.ErrConflict},
		{name: "closed_after_open", after: "close", want: service.ErrConflict},
		{name: "deadline_reached", after: "expire", want: service.ErrConflict},
		{name: "non_interaction", kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, openError: service.ErrInvalid, want: service.ErrInvalid},
		{name: "missing_effect", before: "missing", openError: service.ErrNotFound, want: service.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			s, sid, wake := executionService(t)
			kind := tc.kind
			if kind == v2.EffectKind_EFFECT_KIND_UNSPECIFIED {
				kind = v2.EffectKind_EFFECT_KIND_INTERACTION
			}
			in, resp := submitInteractionEffect(t, s, sid, "user", kind, nil)
			apply := func(action string) {
				t.Helper()
				switch action {
				case "cancel":
					requireInteractionError(t, s.CancelEffect(ctx, sid, in.EffectID), nil)
				case "close":
					requireInteractionError(t, s.Close(ctx, sid, "service", "test"), nil)
				case "expire":
					s.Store.Clock.(*clock.Fake).Advance(in.Deadline.Sub(s.Store.Clock.Now()))
				case "missing":
					id, err := s.Store.IDs.ForSession("eff", sid)
					requireInteractionError(t, err, nil)
					in.EffectID, resp.EffectID = id, id
				}
			}
			apply(tc.before)
			requireInteractionError(t, s.OpenInteraction(ctx, sid, in), tc.openError)
			apply(tc.after)
			before, err := s.Load(ctx, sid)
			requireInteractionError(t, err, nil)
			wakes := wake.count
			requireInteractionError(t, s.RespondInteraction(ctx, sid, resp), tc.want)
			if tc.after == "close" {
				requireInteractionError(t, s.OpenInteraction(ctx, sid, in), service.ErrConflict)
				row, err := s.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: in.EffectID})
				requireInteractionError(t, err, nil)
				if row.AcceptsLateEvidence {
					t.Fatal("交互效果账本允许迟到证据")
				}
				requireInteractionError(t, s.RecordEffectEvidence(ctx, interactionEvidence(row)), effect.ErrTransition)
			}
			after, err := s.Load(ctx, sid)
			requireInteractionError(t, err, nil)
			if after.Seq != before.Seq || wake.count != wakes {
				t.Fatal("拒绝的交互改变了日志或唤醒状态")
			}
		})
	}
}

type legacyLateInteractionEffects struct{ effect.Effects }

func (s legacyLateInteractionEffects) Create(ctx context.Context, row effect.Effect) (effect.Effect, error) {
	row.AcceptsLateEvidence = true
	return s.Effects.Create(ctx, row)
}

func TestInteractionRejectsLateEvidenceForLegacyRow(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	tx := s.ExecutionTransaction
	s.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, run func(context.Context, service.ExecutionStores) error) error {
		return tx(ctx, scope, func(ctx context.Context, stores service.ExecutionStores) error {
			stores.Effects = legacyLateInteractionEffects{stores.Effects}
			return run(ctx, stores)
		})
	}
	in, _ := submitInteractionEffect(t, s, sid, "user", v2.EffectKind_EFFECT_KIND_INTERACTION, nil)
	requireInteractionError(t, s.OpenInteraction(ctx, sid, in), nil)
	row, err := s.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: in.EffectID})
	requireInteractionError(t, err, nil)
	if !row.AcceptsLateEvidence {
		t.Fatal("测试未构造旧交互账本")
	}
	requireInteractionError(t, s.Close(ctx, sid, "service", "test"), nil)
	requireInteractionError(t, s.RecordEffectEvidence(ctx, interactionEvidence(row)), effect.ErrTransition)
	after, err := s.Effects.Get(ctx, row.Key)
	requireInteractionError(t, err, nil)
	if after.OutcomeKnowledge != effect.Pending {
		t.Fatalf("拒绝迟到证据后账本状态 = %s", after.OutcomeKnowledge)
	}
}

func interactionEvidence(row effect.Effect) effect.Evidence {
	return effect.Evidence{Key: row.Key, AdapterID: row.AdapterID, Recipient: row.Recipient,
		ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, ReceiverReceiptID: "late-response", Outcome: effect.Succeeded}
}

func TestInteractionResponseArtifactBinding(t *testing.T) {
	ctx := t.Context()
	s, sid, wake := executionService(t)
	artifacts := &artifact.Service{Meta: artifact.NewMemMeta(), Blobs: artifact.NewMemBlobs(),
		IDs: s.Store.IDs, Clock: s.Store.Clock, Deletions: s.Deletions}
	s.Artifacts = artifacts
	in, resp := submitInteractionEffect(t, s, sid, "user", v2.EffectKind_EFFECT_KIND_INTERACTION, nil)
	requireInteractionError(t, s.OpenInteraction(ctx, sid, in), nil)
	st, err := s.Load(ctx, sid)
	requireInteractionError(t, err, nil)
	wakes := wake.count

	resp.ResponseRef = artifact.URI("missing")
	requireInteractionError(t, s.RespondInteraction(ctx, sid, resp), artifact.ErrNotFound)
	meta, err := artifacts.Put(ctx, sid, "response.json", "application/json", strings.NewReader("{\"approved\":true}"))
	requireInteractionError(t, err, nil)
	resp.ResponseRef = artifact.URI(meta.ID)
	requireInteractionError(t, s.RespondInteraction(ctx, sid, resp), service.ErrInvalid)

	resp.ResponseSHA256 = meta.SHA256
	requireInteractionError(t, artifacts.BlockSession(ctx, sid), nil)
	requireInteractionError(t, s.RespondInteraction(ctx, sid, resp), artifact.ErrNotFound)
	after, err := s.Load(ctx, sid)
	requireInteractionError(t, err, nil)
	if after.Seq != st.Seq || wake.count != wakes {
		t.Fatal("无效工件响应写入事件或唤醒执行")
	}
}

func TestInteractionExternalResponderProvenance(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	in, resp := submitInteractionEffect(t, s, sid, "external-device", v2.EffectKind_EFFECT_KIND_INTERACTION, nil)
	resp.Responder = "external-device"
	requireInteractionError(t, s.OpenInteraction(ctx, sid, in), nil)
	for _, provenance := range []v2.Provenance{v2.Provenance_PROVENANCE_USER_DIRECT,
		v2.Provenance_PROVENANCE_PLATFORM_SYSTEM, v2.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE} {
		resp.Provenance = provenance
		requireInteractionError(t, s.RespondInteraction(ctx, sid, resp), policy.ErrDenied)
	}
	resp.Provenance = v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
	requireInteractionError(t, s.RespondInteraction(ctx, sid, resp), nil)
}

func requireInteractionError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

func TestProposalConsentDeclarationUsesVerifiedBusinessLine(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	cs := consent.NewMem()
	s.Policy = &policy.Evaluator{Clock: s.Store.Clock, Consents: cs, Revocations: revocation.Checker{Store: revocation.NewMem()}}
	s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{ExitKind: policy.ExitCapabilityAdapter, AdapterID: "adapter", AllowWithoutApproval: true,
			Capability: &v2.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "1", CanonicalizerVersion: "jcs",
				AllowedDataLabels: []string{"consent:health", "origin:bl:foreign"}},
			ReconcileUntil: s.Store.Clock.Now().Add(time.Hour)}, nil
	}
	if err := cs.Put(ctx, "foreign", "user", consent.Kind("health"), s.Store.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	p := baseProposal()
	params := []byte(`{"message":"ok"}`)
	hash, err := jcs.ParamsSHA256(params)
	if err != nil {
		t.Fatal(err)
	}
	p.Intents = []*v2.EffectIntent{{IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "send", CapabilityVersion: "1",
		Recipient: "destination", Resource: "resource", ParamsJson: params,
		SafetyProjection: &v2.SafetyProjection{Recipient: "destination", PayloadSha256: hash},
		DataLabels:       []string{"consent:health", "origin:bl:foreign"}}}
	if _, err := s.SubmitProposal(ctx, sid, p, nil); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("提案用自报业务线替代权威主体 %v", err)
	}
	if err := cs.Put(ctx, "biz", "user", consent.Kind("health"), s.Store.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SubmitProposal(ctx, sid, p, nil); err != nil {
		t.Fatalf("权威主体登记后仍拒绝 %v", err)
	}
}
