// Package effecttest 是效果账本与提案回执的存储一致性套件。
package effecttest

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

type Stores struct {
	Effects   effect.Effects
	Proposals effect.ProposalReceipts
	Deletions lifecycle.Deletions
}

const session = "ses_v1_000_000_effecttest"

var digest = strings.Repeat("a", 64)

func run(t *testing.T, factory func(*testing.T, clock.Clock) Stores, name string, test func(*testing.T, Stores, *clock.Fake)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		c := clock.NewFake(time.Unix(1700000000, 0))
		test(t, factory(t, c), c)
	})
}

func Run(t *testing.T, newStores func(*testing.T, clock.Clock) Stores) {
	t.Helper()
	run(t, newStores, "proposal", proposals)
	run(t, newStores, "cancel", cancellation)
	run(t, newStores, "late_evidence", lateEvidence)
	run(t, newStores, "claim", claim)
	run(t, newStores, "tombstone", tombstone)
}

func proposal(t *testing.T) effect.ProposalReceipt {
	t.Helper()
	id, err := ids.WithSession("prop", "one", session)
	must(t, err)
	return effect.ProposalReceipt{SessionID: session, ProposalID: id, ProposalDigest: digest, AcceptedSeq: 7, ResultJSON: json.RawMessage(`{"ok":true}`)}
}

func proposals(t *testing.T, s Stores, c *clock.Fake) {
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

func cancellation(t *testing.T, s Stores, c *clock.Fake) {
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

func lateEvidence(t *testing.T, s Stores, c *clock.Fake) {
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

func claim(t *testing.T, s Stores, c *clock.Fake) {
	ctx := t.Context()
	in := newEffect(t, c, "claim")
	in.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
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

func tombstone(t *testing.T, s Stores, c *clock.Fake) {
	ctx := t.Context()
	in := newEffect(t, c, "delete")
	p := proposal(t)
	_, err := s.Proposals.PutProposalReceipt(ctx, p)
	must(t, err)
	_, err = s.Effects.Create(ctx, in)
	must(t, err)
	started, err := s.Effects.MarkDispatchStarted(ctx, in.Key, effect.Dispatch{})
	must(t, err)
	_, _, err = s.Effects.RecordEvidence(ctx, evidence(started, "pending", effect.Pending))
	must(t, err)

	_, err = s.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: session, BusinessLine: "bl", Reason: lifecycle.ReasonErasure, RequestedAt: c.Now()})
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
