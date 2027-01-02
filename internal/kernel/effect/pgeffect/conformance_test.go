package pgeffect_test

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

type effectTestStores struct {
	Effects   effect.Effects
	Proposals effect.ProposalReceipts
	Deletions lifecycle.Deletions
}

const session = "ses_v1_000_000_effecttest"

var digest = strings.Repeat("a", 64)

func runEffectCase(t *testing.T, factory func(*testing.T, clock.Clock) effectTestStores, name string, test func(*testing.T, effectTestStores, *clock.Fake)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		c := clock.NewFake(time.Unix(1700000000, 0))
		test(t, factory(t, c), c)
	})
}

func runEffectConformance(t *testing.T, newStores func(*testing.T, clock.Clock) effectTestStores) {
	t.Helper()
	runEffectCase(t, newStores, "proposal", proposals)
	runEffectCase(t, newStores, "cancel", cancellation)
	runEffectCase(t, newStores, "late_evidence", lateEvidence)
	runEffectCase(t, newStores, "receipt_identity", receiptIdentity)
	runEffectCase(t, newStores, "complete_output", completeOutput)
	runEffectCase(t, newStores, "claim", claim)
	runEffectCase(t, newStores, "tombstone", tombstone)
	runEffectCase(t, newStores, "approved_execution", approvedExecution)
	runEffectCase(t, newStores, "execution_race", executionRace)
	runEffectCase(t, newStores, "execution_guards", executionGuards)
	runEffectCase(t, newStores, "prepare", prepare)
}

func proposal(t *testing.T) effect.ProposalReceipt {
	t.Helper()
	id, err := ids.WithSession("prop", "one", session)
	must(t, err)
	return effect.ProposalReceipt{SessionID: session, ProposalID: id, ProposalDigest: digest, AcceptedSeq: 7, ResultJSON: json.RawMessage(`{"ok":true}`)}
}

func proposals(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	in := proposal(t)
	const writers = 8
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			got, err := s.Proposals.PutProposalReceipt(ctx, in)
			if err != nil || got.AcceptedSeq != in.AcceptedSeq || !got.CreatedAt.Equal(c.Now()) {
				t.Errorf("put = %+v, %v", got, err)
			}
		})
	}
	wg.Wait()
	first, err := s.Proposals.GetProposalReceipt(ctx, in.SessionID, in.ProposalID)
	must(t, err)
	in.AcceptedSeq++
	in.ResultJSON = json.RawMessage(`false`)
	c.Advance(time.Minute)
	got, err := s.Proposals.PutProposalReceipt(ctx, in)
	must(t, err)
	if got.AcceptedSeq != first.AcceptedSeq || string(got.ResultJSON) != string(first.ResultJSON) || !got.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("original = %+v, retry = %+v", first, got)
	}
	in.ProposalDigest = strings.Repeat("b", 64)
	_, err = s.Proposals.PutProposalReceipt(ctx, in)
	wantError(t, err, effect.ErrConflict)
	must(t, s.Proposals.DeleteSession(ctx, session))
	_, err = s.Proposals.GetProposalReceipt(ctx, in.SessionID, in.ProposalID)
	wantError(t, err, effect.ErrNotFound)
}

func newEffect(t *testing.T, c clock.Clock, token string) effect.Effect {
	t.Helper()
	key, err := effect.NewKey(ids.Generator(func() string { return token }), session)
	must(t, err)
	return effect.Effect{Key: key, ExecID: "exec", AdapterID: "adapter", CapabilityID: "capability",
		CapabilityVersion: "v1", Recipient: "recipient", Resource: "resource", DispatchStage: effect.Ready,
		ParamsSHA256: digest, ProjectionSHA256: digest, ReconcileUntil: c.Now().Add(time.Hour), AcceptsLateEvidence: true}
}

func evidence(e effect.Effect, receipt string, outcome effect.OutcomeKnowledge) effect.Evidence {
	return effect.Evidence{Key: e.Key, ReceiverReceiptID: receipt, DispatchEpoch: e.DispatchEpoch, Outcome: outcome,
		AdapterID: e.AdapterID, Recipient: e.Recipient, ParamsSHA256: e.ParamsSHA256}
}

func cancellation(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	for _, stage := range []effect.DispatchStage{effect.Planned, effect.AwaitingApproval, effect.Ready} {
		in := newEffect(t, c, string(stage))
		in.DispatchStage = stage
		_, err := s.Effects.Create(ctx, in)
		must(t, err)
		got, err := s.Effects.RequestCancel(ctx, in.Key)
		must(t, err)
		if got.DispatchStage != stage || got.CancelDisposition != effect.CancelledBeforeDispatch || got.OutcomeKnowledge != effect.FailedConfirmed {
			t.Fatalf("cancel before dispatch = %+v", got)
		}
		_, err = s.Effects.MarkDispatchStarted(ctx, in.Key, effect.Dispatch{})
		wantError(t, err, effect.ErrTransition)
	}
	in := newEffect(t, c, "race")
	_, err := s.Effects.Create(ctx, in)
	must(t, err)
	var wg sync.WaitGroup
	wg.Go(func() {
		_, err := s.Effects.MarkDispatchStarted(ctx, in.Key, effect.Dispatch{})
		if err != nil && !errors.Is(err, effect.ErrTransition) {
			t.Error(err)
		}
	})
	wg.Go(func() {
		if _, err := s.Effects.RequestCancel(ctx, in.Key); err != nil {
			t.Error(err)
		}
	})
	wg.Wait()
	got, err := s.Effects.Get(ctx, in.Key)
	must(t, err)
	if got.DispatchStage == effect.DispatchStarted {
		if got.CancelDisposition != effect.CancelRequested || got.OutcomeKnowledge != effect.Pending {
			t.Fatalf("in-flight cancellation = %+v", got)
		}
	} else if got.CancelDisposition != effect.CancelledBeforeDispatch || got.DeliveryNo != 0 {
		t.Fatalf("pre-dispatch cancellation = %+v", got)
	}
}

func receiptIdentity(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	in := newEffect(t, c, "identity")
	_, err := s.Effects.Create(ctx, in)
	must(t, err)
	row, err := s.Effects.MarkDispatchStarted(ctx, in.Key, effect.Dispatch{})
	must(t, err)
	ev := evidence(row, "success", effect.Succeeded)
	ev.EvidenceRef, ev.EvidenceSHA256, ev.EvidenceMediaType = "proof", digest, "text/plain"
	ev.Labels = []string{"sensitivity:private", "origin:bl:acme"}
	original, inserted, err := s.Effects.RecordEvidence(ctx, ev)
	must(t, err)
	if !inserted || ev.Labels[0] != "sensitivity:private" {
		t.Fatal("first evidence missing or caller's labels mutated")
	}
	for name, change := range map[string]func(*effect.Evidence){
		"outcome":    func(v *effect.Evidence) { v.Outcome = effect.FailedConfirmed },
		"ref":        func(v *effect.Evidence) { v.EvidenceRef = "other" },
		"digest":     func(v *effect.Evidence) { v.EvidenceSHA256 = strings.Repeat("b", 64) },
		"media_type": func(v *effect.Evidence) { v.EvidenceMediaType = "text/html" },
		"untrusted":  func(v *effect.Evidence) { v.Untrusted = true },
		"labels":     func(v *effect.Evidence) { v.Labels = []string{"origin:bl:acme"} },
	} {
		v := ev
		change(&v)
		if _, inserted, err := s.Effects.RecordEvidence(ctx, v); inserted || !errors.Is(err, effect.ErrConflict) {
			t.Errorf("same receipt ID with changed %s: inserted=%t err=%v", name, inserted, err)
		}
	}
	// 接收时会话已关闭、标签顺序或重复次数变化都不改变证据本身。
	ev.AfterClose = true
	ev.Labels = []string{"origin:bl:acme", "sensitivity:private", "origin:bl:acme"}
	c.Advance(time.Second)
	current, inserted, err := s.Effects.RecordEvidence(ctx, ev)
	must(t, err)
	if inserted || current != original {
		t.Fatal("replay replaced the original receipt or effect")
	}
}

func lateEvidence(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	in := newEffect(t, c, "late")
	_, err := s.Effects.Create(ctx, in)
	must(t, err)
	_, err = s.Effects.Create(ctx, in)
	wantError(t, err, effect.ErrConflict)
	dispatched, err := s.Effects.MarkDispatchStarted(ctx, in.Key, effect.Dispatch{})
	must(t, err)
	_, err = s.Effects.RequestCancel(ctx, in.Key)
	must(t, err)
	ev := evidence(dispatched, "success", effect.Succeeded)
	ev.AfterClose = true
	invalid := ev
	invalid.Recipient = "another"
	_, _, err = s.Effects.RecordEvidence(ctx, invalid)
	wantError(t, err, effect.ErrInvalid)
	got, inserted, err := s.Effects.RecordEvidence(ctx, ev)
	must(t, err)
	if !inserted || got.OutcomeKnowledge != effect.Succeeded || got.CancelDisposition != effect.CancelRequested {
		t.Fatalf("success after cancellation = %+v, inserted=%v", got, inserted)
	}
	_, inserted, err = s.Effects.RecordEvidence(ctx, ev)
	must(t, err)
	if inserted {
		t.Fatal("duplicate receipt inserted")
	}
	invalid = ev
	invalid.Outcome = effect.FailedConfirmed
	_, _, err = s.Effects.RecordEvidence(ctx, invalid)
	wantError(t, err, effect.ErrConflict)
	cancel := evidence(dispatched, "cancel", effect.FailedConfirmed)
	cancel.CancellationVerified = true
	_, _, err = s.Effects.RecordEvidence(ctx, cancel)
	wantError(t, err, effect.ErrInvalid)
	cancel.EvidenceRef = "receiver-proof"
	got, inserted, err = s.Effects.RecordEvidence(ctx, cancel)
	must(t, err)
	if !inserted || got.OutcomeKnowledge != effect.ConflictedReview || got.CancelDisposition != effect.CancellationAcknowledged {
		t.Fatalf("contradictory evidence = %+v, inserted=%v", got, inserted)
	}
	ev.ReceiverReceiptID = "success-again"
	got, inserted, err = s.Effects.RecordEvidence(ctx, ev)
	must(t, err)
	if !inserted || got.OutcomeKnowledge != effect.ConflictedReview {
		t.Fatalf("late terminal evidence overwrote conflict: %+v", got)
	}
	disallowed := newEffect(t, c, "disallowed")
	disallowed.AcceptsLateEvidence = false
	_, err = s.Effects.Create(ctx, disallowed)
	must(t, err)
	dispatched, err = s.Effects.MarkDispatchStarted(ctx, disallowed.Key, effect.Dispatch{})
	must(t, err)
	ev = evidence(dispatched, "closed", effect.Succeeded)
	ev.AfterClose = true
	_, _, err = s.Effects.RecordEvidence(ctx, ev)
	wantError(t, err, effect.ErrTransition)
}

func claim(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	in := newEffect(t, c, "claim")
	in.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	in.IdempotencyWindowSeconds = 30
	_, err := s.Effects.Create(ctx, in)
	must(t, err)
	started, err := s.Effects.MarkDispatchStarted(ctx, in.Key, effect.Dispatch{ReconcileAt: c.Now().Add(time.Second)})
	must(t, err)
	ch, err := s.Effects.ClaimDueReconciles(ctx, time.Second, 1)
	must(t, err)
	if len(ch) != 0 {
		t.Fatal("claimed before due")
	}
	c.Advance(time.Second)
	ch, err = s.Effects.ClaimDueReconciles(ctx, time.Second, 1)
	must(t, err)
	if len(ch) != 1 || ch[0].Key != in.Key || ch[0].ReconcileClaim != 1 {
		t.Fatalf("claimed = %+v", ch)
	}
	retry, err := s.Effects.MarkDispatchStarted(ctx, in.Key, effect.Dispatch{Claim: ch[0].ReconcileClaim})
	must(t, err)
	if retry.DeliveryNo != 2 || retry.DispatchEpoch != started.DispatchEpoch || !retry.DispatchedAt.Equal(started.DispatchedAt) {
		t.Fatalf("retry = %+v", retry)
	}
	_, err = s.Effects.MarkDispatchStarted(ctx, in.Key, effect.Dispatch{Claim: ch[0].ReconcileClaim})
	wantError(t, err, effect.ErrTransition)
	other, err := s.Effects.ClaimDueReconciles(ctx, time.Second, 1)
	must(t, err)
	if len(other) != 0 {
		t.Fatalf("double claim = %+v", other)
	}
	c.Advance(time.Second)
	other, err = s.Effects.ClaimDueReconciles(ctx, time.Second, 1)
	must(t, err)
	if len(other) != 1 || other[0].ReconcileClaim != 2 {
		t.Fatalf("reclaimed = %+v", other)
	}
	_, err = s.Effects.FinishReconcile(ctx, in.Key, ch[0].ReconcileClaim, time.Time{})
	wantError(t, err, effect.ErrClaimLost)
	got, err := s.Effects.FinishReconcile(ctx, in.Key, other[0].ReconcileClaim, time.Time{})
	must(t, err)
	if got.OutcomeKnowledge != effect.Unknown || !got.NextReconcileAt.IsZero() {
		t.Fatalf("unknown = %+v", got)
	}
	got, inserted, err := s.Effects.RecordEvidence(ctx, evidence(started, "late", effect.Succeeded))
	must(t, err)
	if !inserted || got.OutcomeKnowledge != effect.Succeeded {
		t.Fatalf("late success = %+v, inserted=%v", got, inserted)
	}
}

func tombstone(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	in := newEffect(t, c, "delete")
	p := proposal(t)
	_, err := s.Proposals.PutProposalReceipt(ctx, p)
	must(t, err)
	_, err = s.Effects.Create(ctx, in)
	must(t, err)
	started, err := s.Effects.MarkDispatchStarted(ctx, in.Key, effect.Dispatch{})
	must(t, err)
	permit := newIssuer(t, c).permit(t, started)
	_, _, err = s.Effects.RecordEvidence(ctx, evidence(started, "pending", effect.Pending))
	must(t, err)

	_, err = s.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: session, BusinessLine: "bl", Reason: "end_user", RequestedAt: c.Now()})
	must(t, err)
	_, _, err = s.Effects.RecordEvidence(ctx, evidence(started, "late", effect.Succeeded))
	wantError(t, err, effect.ErrDeleted)
	rows, err := s.Effects.ClaimDueReconciles(ctx, time.Second, 1)
	must(t, err)
	if len(rows) != 0 {
		t.Fatalf("claimed deleted effects: %+v", rows)
	}
	must(t, s.Effects.DeleteSession(ctx, session))
	must(t, s.Proposals.DeleteSession(ctx, session))
	_, err = s.Proposals.GetProposalReceipt(ctx, p.SessionID, p.ProposalID)
	wantError(t, err, effect.ErrNotFound)
	_, err = s.Proposals.PutProposalReceipt(ctx, p)
	wantError(t, err, effect.ErrDeleted)
	_, err = s.Effects.Get(ctx, in.Key)
	wantError(t, err, effect.ErrNotFound)
	_, err = s.Effects.Create(ctx, in)
	wantError(t, err, effect.ErrDeleted)
	_, err = s.Effects.ConsumeExecution(ctx, in.Key, permit)
	wantError(t, err, effect.ErrDeleted)
	_, err = s.Effects.BumpAuthorizationEpoch(ctx, in.Key)
	wantError(t, err, effect.ErrDeleted)
	has, err := s.Effects.HasSession(ctx, session)
	must(t, err)
	if has {
		t.Fatal("deleted session revived")
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

type issuer struct {
	effect.Approval
	keys  *auth.KernelKeyring
	input effect.ApprovalInput
}

func newIssuer(t *testing.T, c clock.Clock) issuer {
	t.Helper()
	keys, err := auth.NewKernelKeyring(c, effect.MaxApprovalTTL)
	must(t, err)
	must(t, keys.GenerateKey(auth.PurposeApprovalProof, "bl", "approval"))
	must(t, keys.GenerateKey(auth.PurposeExecutionProof, "bl", "execution"))
	return issuer{Approval: effect.Approval{Clock: c, IDs: ids.Sequential("issuer")}, keys: keys}
}

func (i issuer) permit(t *testing.T, e effect.Effect) effect.VerifiedExecution {
	t.Helper()
	now := i.Clock.Now()
	if e.DispatchEpoch < 0 || e.DeliveryNo < 0 {
		t.Fatalf("negative effect counters: dispatch_epoch=%d delivery_no=%d", e.DispatchEpoch, e.DeliveryNo)
	}
	var dispatchEpoch, deliveryNo uint64
	if e.DispatchEpoch >= 0 {
		dispatchEpoch = uint64(e.DispatchEpoch)
	}
	if e.DeliveryNo >= 0 {
		deliveryNo = uint64(e.DeliveryNo)
	}
	b := auth.ExecutionProofBinding{
		ProtocolVersion: 1, Audience: e.AdapterID, BusinessLine: "bl", EndUser: "user",
		SessionID: e.SessionID, ExecID: e.ExecID, EffectID: e.EffectID,
		AdapterID: e.AdapterID, ReceiverID: "receiver", Recipient: e.Recipient, Resource: e.Resource,
		Operation: "write", CapabilityID: e.CapabilityID, CapabilityVersion: e.CapabilityVersion,
		CanonicalizerVersion: "jcs", PolicyVersion: "v1", DataLabelsSHA256: digest,
		ParamsSHA256: e.ParamsSHA256, ProjectionSHA256: e.ProjectionSHA256,
		DispatchEpoch: dispatchEpoch, DeliveryNo: deliveryNo, SessionSeq: 1,
		RevocationEpoch: e.AuthorizationEpoch, Deadline: now.Add(time.Minute),
		ApprovalRequired: e.ApprovalProofID != "", ApprovalJTI: e.ApprovalProofID,
	}
	id, err := i.IDs.ForSession("proof", session)
	must(t, err)
	token, err := i.keys.SignExecutionProof("bl", b, auth.KernelTokenLifetime{
		JTI: id, IssuedAt: now, ExpiresAt: now.Add(30 * time.Second),
	})
	must(t, err)
	in := effect.ControlledExecutionInput{Domain: "bl", Binding: b, ExecutionToken: token}
	if b.ApprovalRequired {
		in.ApprovalToken, in.ApprovalInput = e.ApprovalProofToken, i.input
	}
	permit, err := i.VerifyControlledExecution(t.Context(), i.keys, in)
	must(t, err)
	if permit.ExecutionJTI() != id || !permit.ExecutionExpiresAt().Equal(now.Add(30*time.Second)) ||
		permit.ApprovalJTI() != e.ApprovalProofID || permit.RevocationEpoch() != e.AuthorizationEpoch {
		t.Fatal("verified permit differs from signed claims")
	}
	return permit
}

func approvedExecution(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	i := newIssuer(t, c)
	e := newEffect(t, c, "approved")
	e.DispatchStage = effect.AwaitingApproval
	e.IdempotencyMode, e.IdempotencyWindowSeconds = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY, 60
	raw := []byte(`{"value":1}`)
	sha, err := jcs.ParamsSHA256(raw)
	must(t, err)
	i.input = effect.ApprovalInput{
		ApprovalTarget: effect.ApprovalTarget{Key: e.Key, Audience: e.AdapterID, Domain: "bl",
			CapabilityID: e.CapabilityID, CapabilityVersion: e.CapabilityVersion, Recipient: e.Recipient,
			Resource: e.Resource, Approver: "approver", RevocationEpoch: 1},
		ParamsJSON: raw, Projection: &v1.SafetyProjection{Recipient: e.Recipient, PayloadSha256: sha},
	}
	b, err := i.Bind(ctx, i.input)
	must(t, err)
	e.ParamsSHA256, e.ProjectionSHA256 = b.ParamsSHA256, b.ProjectionSHA256
	_, err = s.Effects.Create(ctx, e)
	must(t, err)
	proof, err := i.Sign(ctx, i.keys, i.input, time.Minute)
	must(t, err)
	approval, err := i.VerifyApproval(ctx, i.keys, proof.Token, i.input)
	must(t, err)
	_, err = s.Effects.Approve(ctx, e.Key, approval)
	must(t, err)
	dispatch, err := i.VerifyDispatch(ctx, i.keys, proof.Token, i.input)
	must(t, err)
	first, err := s.Effects.MarkDispatchStarted(ctx, e.Key, effect.Dispatch{Proof: dispatch})
	must(t, err)
	exempt := first
	exempt.ApprovalProofID = ""
	_, err = s.Effects.ConsumeExecution(ctx, e.Key, i.permit(t, exempt))
	wantError(t, err, auth.ErrInvalidKernelToken)

	consume := func(p effect.VerifiedExecution, delivery int64) {
		t.Helper()
		got, err := s.Effects.ConsumeExecution(ctx, e.Key, p)
		must(t, err)
		stored, err := s.Effects.Get(ctx, e.Key)
		must(t, err)
		if got != stored || !got.ApprovalConsumed || got.ApprovalProofID != proof.ID ||
			got.ConsumedDeliveryNo != delivery || got.ExecutionProofID != p.ExecutionJTI() ||
			got.ExecutionProofExpiresAt != p.ExecutionExpiresAt().UTC() {
			t.Fatalf("incorrect consumption record for delivery %d", delivery)
		}
		_, err = s.Effects.ConsumeExecution(ctx, e.Key, p)
		wantError(t, err, effect.ErrReplay)
		wantError(t, err, effect.ErrDeliveryConsumed)
	}
	p := i.permit(t, first)
	consume(p, 1)
	rows, err := s.Effects.ClaimDueReconciles(ctx, time.Second, 1)
	must(t, err)
	if len(rows) != 1 || rows[0].ConsumedDeliveryNo != 1 {
		t.Fatal("missing first consumption on retry claim")
	}
	retry, err := s.Effects.MarkDispatchStarted(ctx, e.Key, effect.Dispatch{Proof: dispatch, Claim: rows[0].ReconcileClaim})
	must(t, err)
	_, err = s.Effects.ConsumeExecution(ctx, e.Key, p)
	wantError(t, err, auth.ErrInvalidKernelToken)
	consume(i.permit(t, retry), 2)
}

func executionRace(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	i := newIssuer(t, c)
	e, err := s.Effects.Create(ctx, newEffect(t, c, "concurrent"))
	must(t, err)
	started, err := s.Effects.MarkDispatchStarted(ctx, e.Key, effect.Dispatch{})
	must(t, err)
	old := i.permit(t, started)
	bumped, err := s.Effects.BumpAuthorizationEpoch(ctx, e.Key)
	must(t, err)
	if bumped.AuthorizationEpoch != 2 {
		t.Fatal("incorrect authorization epoch")
	}
	_, err = s.Effects.ConsumeExecution(ctx, e.Key, old)
	wantError(t, err, auth.ErrInvalidKernelToken)

	// 两张不同的合法许可竞争同一投递，防重键必须是投递序号。
	start := make(chan struct{})
	results := make(chan error, 2)
	for range 2 {
		p := i.permit(t, bumped)
		go func() {
			<-start
			_, err := s.Effects.ConsumeExecution(ctx, e.Key, p)
			results <- err
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a != nil {
		a, b = b, a
	}
	must(t, a)
	wantError(t, b, effect.ErrReplay)
	wantError(t, b, effect.ErrDeliveryConsumed)
	stored, err := s.Effects.Get(ctx, e.Key)
	must(t, err)
	if stored.ApprovalConsumed || stored.ConsumedDeliveryNo != 1 || stored.AuthorizationEpoch != 2 || stored.ExecutionProofID == "" {
		t.Fatal("incorrect exempt consumption record")
	}
}

func executionGuards(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	i := newIssuer(t, c)
	start := func(name string, ttl time.Duration) effect.Effect {
		t.Helper()
		e := newEffect(t, c, name)
		e.ReconcileUntil = c.Now().Add(ttl)
		_, err := s.Effects.Create(ctx, e)
		must(t, err)
		got, err := s.Effects.MarkDispatchStarted(ctx, e.Key, effect.Dispatch{})
		must(t, err)
		return got
	}
	e := start("guards", time.Minute)
	_, err := s.Effects.ConsumeExecution(ctx, e.Key, effect.VerifiedExecution{})
	wantError(t, err, auth.ErrInvalidKernelToken)
	for name, change := range map[string]func(*effect.Effect){
		"session":    func(e *effect.Effect) { e.SessionID += "x" },
		"effect":     func(e *effect.Effect) { e.EffectID += "x" },
		"execution":  func(e *effect.Effect) { e.ExecID += "x" },
		"adapter":    func(e *effect.Effect) { e.AdapterID += "x" },
		"recipient":  func(e *effect.Effect) { e.Recipient += "x" },
		"resource":   func(e *effect.Effect) { e.Resource += "x" },
		"capability": func(e *effect.Effect) { e.CapabilityID += "x" },
		"version":    func(e *effect.Effect) { e.CapabilityVersion += "x" },
		"delivery":   func(e *effect.Effect) { e.DeliveryNo++ },
		"dispatch":   func(e *effect.Effect) { e.DispatchEpoch++ },
		"params":     func(e *effect.Effect) { e.ParamsSHA256 = strings.Repeat("b", 64) },
		"projection": func(e *effect.Effect) { e.ProjectionSHA256 = strings.Repeat("c", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			changed := e
			change(&changed)
			_, err := s.Effects.ConsumeExecution(ctx, e.Key, i.permit(t, changed))
			wantError(t, err, auth.ErrInvalidKernelToken)
		})
	}
	p := i.permit(t, e)
	_, err = s.Effects.RequestCancel(ctx, e.Key)
	must(t, err)
	_, err = s.Effects.ConsumeExecution(ctx, e.Key, p)
	wantError(t, err, effect.ErrTransition)

	short := start("reconcile", time.Second)
	long := start("expiry", time.Hour)
	reconcile, expiry := i.permit(t, short), i.permit(t, long)
	c.Advance(time.Second)
	_, err = s.Effects.ConsumeExecution(ctx, short.Key, reconcile)
	wantError(t, err, effect.ErrTransition)
	c.Advance(29 * time.Second)
	_, err = s.Effects.ConsumeExecution(ctx, long.Key, expiry)
	wantError(t, err, auth.ErrExecutionExpired)
}

func prepare(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	for _, name := range []string{"cancel", "complete"} {
		in := newEffect(t, c, name)
		in.PreparedCommand, in.DisplayManifestJCS, in.ResourceVersion = "\x00cmd\xff", `{"value":"展示"}`, "v7"
		in.AuthorizationEpoch, in.ConsumedDeliveryNo = 9, 99
		in.ExecutionProofID, in.ExecutionProofExpiresAt = "injected", c.Now()
		created, err := s.Effects.Create(ctx, in)
		must(t, err)
		got, err := s.Effects.Get(ctx, in.Key)
		must(t, err)
		if got != created || got.AuthorizationEpoch != 1 || got.ConsumedDeliveryNo != 0 ||
			got.ExecutionProofID != "" || !got.ExecutionProofExpiresAt.IsZero() ||
			got.PreparedCommand != in.PreparedCommand || got.DisplayManifestJCS != in.DisplayManifestJCS ||
			got.ResourceVersion != in.ResourceVersion {
			t.Fatal("incorrect initial state or prepare payload")
		}
		if name == "cancel" {
			_, err = s.Effects.RequestCancel(ctx, in.Key)
		} else {
			started, startErr := s.Effects.MarkDispatchStarted(ctx, in.Key, effect.Dispatch{})
			must(t, startErr)
			_, _, err = s.Effects.RecordEvidence(ctx, evidence(started, "done", effect.Succeeded))
		}
		must(t, err)
		got, err = s.Effects.Get(ctx, in.Key)
		must(t, err)
		if got.PreparedCommand != "" || got.DisplayManifestJCS != "" || got.ResourceVersion != in.ResourceVersion {
			t.Fatalf("incorrect prepare cleanup after %s", name)
		}
		_, err = s.Effects.BumpAuthorizationEpoch(ctx, in.Key)
		wantError(t, err, effect.ErrTransition)
	}
}

func completeOutput(t *testing.T, s effectTestStores, c *clock.Fake) {
	ctx := t.Context()
	create := func(id, adapter string) effect.Effect {
		t.Helper()
		in := newEffect(t, c, id)
		in.AdapterID, in.ParamsJSON, in.SafetyProjectionProto = adapter, "{}", "projection"
		_, err := s.Effects.Create(ctx, in)
		must(t, err)
		got, err := s.Effects.Get(ctx, in.Key)
		must(t, err)
		return got
	}
	proof := effect.VerifiedApproval{}
	external := create("remote", "external")
	_, err := s.Effects.CompleteOutput(ctx, external, proof, "r")
	wantError(t, err, effect.ErrInvalid)
	cancelled := create("cancelled", effect.OutputAdapterID)
	_, err = s.Effects.RequestCancel(ctx, cancelled.Key)
	must(t, err)
	_, err = s.Effects.CompleteOutput(ctx, cancelled, proof, "r")
	wantError(t, err, effect.ErrConflict)

	row := create("output", effect.OutputAdapterID)
	stale := row
	stale.ParamsJSON = "other"
	_, err = s.Effects.CompleteOutput(ctx, stale, proof, "r")
	wantError(t, err, effect.ErrConflict)
	// 派发检查通过后回执失败，不能留下半次交付。
	_, err = s.Effects.CompleteOutput(ctx, row, proof, "")
	wantError(t, err, effect.ErrInvalid)
	got, err := s.Effects.Get(ctx, row.Key)
	must(t, err)
	if got != row {
		t.Fatal("failed output changed ledger")
	}

	// 两个 Worker 拿到同一个审核版本，最多一个能写入。
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			_, err := s.Effects.CompleteOutput(ctx, row, proof, "r")
			results <- err
		})
	}
	wg.Wait()
	first, second := <-results, <-results
	if first != nil {
		first, second = second, first
	}
	must(t, first)
	wantError(t, second, effect.ErrConflict)
	got, err = s.Effects.Get(ctx, row.Key)
	must(t, err)
	if got.OutcomeKnowledge != effect.Succeeded || got.DispatchStage != effect.DispatchStarted ||
		got.DeliveryNo != 1 || got.DispatchEpoch != 1 || !got.NextReconcileAt.IsZero() ||
		got.ParamsJSON != "" || got.SafetyProjectionProto != "" {
		t.Fatal("output was not settled and scrubbed exactly once")
	}
	_, inserted, err := s.Effects.RecordEvidence(ctx, evidence(got, "r", effect.Succeeded))
	must(t, err)
	if inserted {
		t.Fatal("missing atomic output receipt")
	}
}
