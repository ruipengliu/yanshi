package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/jcs"
	"yanshi/internal/lifecycle"
	"yanshi/internal/outbox"
	"yanshi/internal/outbox/memoutbox"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
	"yanshi/internal/workqueue/memqueue"
)

type executionWake struct {
	eventlog.WakingLog
	count int
}

func (w *executionWake) AppendAndEnqueue(ctx context.Context, sid string, seq uint64, class workqueue.Class, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	w.count++
	return w.WakingLog.AppendAndEnqueue(ctx, sid, seq, class, envelopes, events...)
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
	wake := &executionWake{WakingLog: log.Waking(memqueue.New(clk))}
	deletions := lifecycle.NewMemDeletionsWithOutbox(notifications)
	ledger, receipts := effect.NewMem(clk, deletions)
	store := &session.Store{Log: log, IDs: gen, Clock: clk, Waking: wake, Outbox: notifications, Deletions: deletions}
	s := &service.Service{
		Store: store, Effects: ledger, ProposalReceipts: receipts, Deletions: deletions,
		EffectApproval: effect.Approval{Clock: clk, IDs: gen},
		// 这些用例单线程验证服务决策，回滚行为由持久存储的事务实现负责。
		ExecutionTransaction: func(ctx context.Context, _ string, f func(context.Context, service.ExecutionStores) error) error {
			return f(ctx, service.ExecutionStores{Store: store, Proposals: receipts, Effects: ledger})
		},
	}
	st := &session.State{SessionID: sid}
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user"}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}},
	); err != nil {
		t.Fatal(err)
	}
	return s, sid, wake
}

func baseProposal() *v1.Proposal {
	return &v1.Proposal{
		ProposalId: "proposal", ExecId: "exec", ExecEpoch: 1, ConsumedSeq: 2,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, NewExactSnapshot: []byte("private"),
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE},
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
	if err := s.Store.Commit(ctx, st.Clone(), &v1.Event{Payload: &v1.Event_InteractionResponded{
		InteractionResponded: &v1.InteractionResponded{InteractionId: "i", ResponseId: "r"},
	}}); err != nil {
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
	if string(st.Executions["exec"].ExactSnapshot) != "private" {
		t.Fatal("request shares recovery state with projection")
	}
	facts, err := s.Store.Log.Read(ctx, sid, 2, 1)
	if err != nil || len(facts) != 1 || facts[0].GetProposalAccepted().GetExecId() != "exec" {
		t.Fatalf("request altered persisted fact: %v", err)
	}
}

func TestExecutionProposalUpgradesBarriers(t *testing.T) {
	ctx := context.Background()
	s, sid, _ := executionService(t)
	st, err := s.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_InteractionResponded{
		InteractionResponded: &v1.InteractionResponded{InteractionId: "i", ResponseId: "r"},
	}}); err != nil {
		t.Fatal(err)
	}
	done := baseProposal()
	done.Control.Kind = v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE
	if _, err := s.SubmitProposal(ctx, sid, done, nil); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("stale terminal control = %v", err)
	}
	p := baseProposal()
	p.Intents = []*v1.EffectIntent{{IntentId: "send", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT}}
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
	var err error
	s.KernelKeys, err = auth.NewKernelKeyring(s.Store.Clock, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.KernelKeys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval"); err != nil {
		t.Fatal(err)
	}
	s.ResolveEffect = func(context.Context, *session.State, *v1.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{
			AdapterID: "adapter", ReconcileUntil: s.Store.Clock.Now().Add(time.Hour),
			Capability: &v1.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "v1", CanonicalizerVersion: "jcs"},
		}, nil
	}
	p := baseProposal()
	params := []byte(`{"message":"ok"}`)
	hash, err := jcs.ParamsSHA256(params)
	if err != nil {
		t.Fatal(err)
	}
	projection := &v1.SafetyProjection{Recipient: "recipient", PayloadSha256: hash, Texts: []string{"ok"}}
	p.Intents = []*v1.EffectIntent{{
		IntentId: "send", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "send", CapabilityVersion: "v1",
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
			if err != nil || !st.DispatchedEffects[id] || sent.DispatchStage != effect.DispatchStarted || sent.DeliveryNo != 1 {
				t.Fatalf("dispatch state is not recorded: %+v, %v", sent, err)
			}
			if _, err := s.EffectApproval.VerifyExecution(ctx, s.KernelKeys, proof.Token, command); err != nil || proof.ID != sent.ApprovalProofID {
				t.Fatalf("dispatch proof is not bound to the command: %v", err)
			}
			if err := s.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: "user"}}}); err != nil {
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
	proof, err := s.EffectApproval.Sign(ctx, s.KernelKeys, command, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DispatchEffect(ctx, sid, id, adapter, proof); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordEffectEvidence(ctx, evidence); err != nil {
		t.Fatal(err)
	}
	if wake.count != beforeWake {
		t.Fatal("late evidence woke the session")
	}
	envelopes, err := s.Store.Outbox.List(ctx, "biz")
	if err != nil || len(envelopes) != 2 || envelopes[1].Kind != outbox.EffectReconciledAfterClose || envelopes[1].CallID != id {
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

type conflictingExecutionLog struct{ eventlog.Log }

func (l conflictingExecutionLog) Append(context.Context, string, uint64, []outbox.Envelope, ...*v1.Event) (uint64, error) {
	return 0, eventlog.ErrConflict
}

func TestExecutionProposalRetriesFromNewTransaction(t *testing.T) {
	ctx := context.Background()
	s, sid, _ := executionService(t)
	provisional, provisionalID, _ := executionService(t)
	if provisionalID != sid {
		t.Fatal("fixture has inconsistent IDs")
	}
	provisional.Store.Log = conflictingExecutionLog{provisional.Store.Log}
	do := s.ExecutionTransaction
	calls := 0
	s.ExecutionTransaction = func(ctx context.Context, sid string, f func(context.Context, service.ExecutionStores) error) error {
		calls++
		if calls > 1 {
			return do(ctx, sid, f)
		}
		err := provisional.ExecutionTransaction(ctx, sid, f)
		if err == nil {
			t.Fatal("provisional append did not conflict")
		}
		st, loadErr := s.Store.Load(ctx, sid)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		if loadErr = s.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
			ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 2, BizVersion: "v1"},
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
