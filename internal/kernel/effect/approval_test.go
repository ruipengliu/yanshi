package effect_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/effecttest"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestMemory(t *testing.T) {
	effecttest.Run(t, func(_ *testing.T, c clock.Clock) effecttest.Stores {
		cores := memstore.New(memstore.Options{Now: c.Now}).CoreStores()
		d := cores.Deletions
		e, p := effect.NewLedger(cores.Effects, c, d), effect.NewProposals(cores.Effects, c, d)
		return effecttest.Stores{Effects: e, Proposals: p, Deletions: d}
	})
}

func approvalFixture(t *testing.T) (effect.Approval, *auth.KernelKeyring, effect.ApprovalInput, *clock.Fake) {
	t.Helper()
	c := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("test")
	sid, err := gen.Session("user")
	must(t, err)
	key, err := effect.NewKey(gen, sid)
	must(t, err)
	r, err := auth.NewKernelKeyring(c, effect.MaxApprovalTTL)
	must(t, err)
	must(t, r.GenerateKey(auth.PurposeApprovalProof, "bl", "approval"))
	target := effect.ApprovalTarget{Key: key, Audience: "adapter", Domain: "bl", CapabilityID: "refund",
		CapabilityVersion: "v1", Recipient: "recipient", Resource: "resource", Approver: "approver", RevocationEpoch: 1}
	raw := []byte(`{"amount":"10","memo":"refund"}`)
	sha, err := jcs.ParamsSHA256(raw)
	must(t, err)
	p := &v1.SafetyProjection{Recipient: target.Recipient, PayloadSha256: sha}
	return effect.Approval{Clock: c, IDs: gen, Artifacts: memstore.New(memstore.Options{}).CoreStores().ArtifactMeta}, r,
		effect.ApprovalInput{ApprovalTarget: target, ParamsJSON: raw, RequiredParams: []string{"amount"}, Projection: p}, c
}

func TestApprovalBinding(t *testing.T) {
	a, r, in, c := approvalFixture(t)
	ctx := t.Context()
	proof, err := a.Sign(ctx, r, in, effect.MaxApprovalTTL)
	must(t, err)
	v, err := auth.NewKernelVerifierFromJWKS(c, effect.MaxApprovalTTL, r.JWKS())
	must(t, err)
	reordered := in
	reordered.ParamsJSON = []byte(`{ "memo":"refund", "amount":"10" }`)
	_, err = a.VerifyApproval(ctx, v, proof.Token, reordered)
	must(t, err)
	for _, test := range []struct {
		name string
		edit func(*effect.ApprovalInput)
	}{
		{"audience", func(i *effect.ApprovalInput) { i.Audience = "other" }},
		{"domain", func(i *effect.ApprovalInput) { i.Domain = "other" }},
		{"capability", func(i *effect.ApprovalInput) { i.CapabilityID = "other" }},
		{"version", func(i *effect.ApprovalInput) { i.CapabilityVersion = "v2" }},
		{"resource", func(i *effect.ApprovalInput) { i.Resource = "other" }},
		{"approver", func(i *effect.ApprovalInput) { i.Approver = "other" }},
		{"revoked", func(i *effect.ApprovalInput) { i.RevocationEpoch++ }},
		{"duplicate", func(i *effect.ApprovalInput) { i.ParamsJSON = []byte(`{"amount":"1","amount":"2"}`) }},
		{"missing", func(i *effect.ApprovalInput) { i.ParamsJSON = []byte(`{}`) }},
		{"precision", func(i *effect.ApprovalInput) { i.ParamsJSON = []byte(`{"amount":9007199254740993}`) }},
		{"effect", func(i *effect.ApprovalInput) { i.Key, _ = effect.NewKey(a.IDs, i.SessionID) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			modified := in
			test.edit(&modified)
			if _, err := a.VerifyDispatch(ctx, v, proof.Token, modified); err == nil {
				t.Fatal("accepted changed binding")
			}
		})
	}
	if _, err := a.Sign(ctx, r, in, effect.MaxApprovalTTL+time.Nanosecond); err == nil {
		t.Fatal("accepted excessive lifetime")
	}
	c.Advance(effect.MaxApprovalTTL)
	if _, err := a.VerifyExecution(ctx, v, proof.Token, in); err == nil {
		t.Fatal("accepted expired proof")
	}
}

func TestPreparedApprovalAndProjection(t *testing.T) {
	a, r, in, _ := approvalFixture(t)
	ctx := t.Context()
	in.ParamsJSON, in.Projection, in.RequiresPrepare = nil, nil, true
	artID, err := a.IDs.ForSession("art", in.SessionID)
	must(t, err)
	must(t, a.Artifacts.Create(ctx, &artifact.Meta{ID: artID, SessionID: in.SessionID}))
	in.Prepared = &v1.PrepareResponse{
		ImmutableCommand: []byte("abc"), DisplayManifestJcs: []byte(`{"amount":"10"}`), ResourceVersion: "version-1",
		SafetyProjection: &v1.SafetyProjection{Recipient: in.Recipient,
			PayloadSha256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
			ArtifactRefs:  []string{artifact.URI(artID)}, ExternalUrls: []string{"https://example.com/ref"}},
	}
	proof, err := a.Sign(ctx, r, in, time.Minute)
	must(t, err)
	_, err = a.VerifyDispatch(ctx, r, proof.Token, in)
	must(t, err)
	in.Prepared.DisplayManifestJcs = []byte(`{"amount":"11"}`)
	if _, err := a.VerifyDispatch(ctx, r, proof.Token, in); err == nil {
		t.Fatal("accepted changed manifest")
	}
	in.Prepared.DisplayManifestJcs = []byte(`{"amount":"10"}`)
	in.Prepared.ResourceVersion = "version-2"
	if _, err := a.VerifyDispatch(ctx, r, proof.Token, in); err == nil {
		t.Fatal("accepted changed resource version")
	}
	in.Prepared.ResourceVersion = "version-1"
	in.Prepared.ImmutableCommand = []byte("changed")
	if _, err := a.VerifyDispatch(ctx, r, proof.Token, in); err == nil {
		t.Fatal("accepted changed command")
	}
	in.Prepared.ImmutableCommand = []byte("abc")
	p := in.Prepared.SafetyProjection
	wrongSlot := "000"
	if artID[7:10] == wrongSlot {
		wrongSlot = "001"
	}
	wrongSlot = artID[:7] + wrongSlot + artID[10:]
	p.ArtifactRefs = []string{artifact.URI(wrongSlot)}
	if _, err := a.Bind(ctx, in); err == nil {
		t.Fatal("accepted wrong-slot artifact")
	}
	must(t, a.Artifacts.Create(ctx, &artifact.Meta{ID: artID, SessionID: in.SessionID + "_other"}))
	p.ArtifactRefs = []string{artifact.URI(artID)}
	if _, err := a.Bind(ctx, in); err == nil {
		t.Fatal("accepted same-slot artifact of another session")
	}
	p.ArtifactRefs = nil
	contentErr := errors.New("content rejected")
	a.CheckContent = func(context.Context, *v1.SafetyProjection) error { return contentErr }
	if _, err := a.Bind(ctx, in); !errors.Is(err, contentErr) {
		t.Fatalf("content check = %v", err)
	}
	a.CheckContent = nil
	for _, raw := range []string{
		"javascript:alert(1)", "https://127.0.0.1/", "https://example.com@evil.example/", "https://app.local/",
		"https://example.com/\xff", "https://example.com/?q=\xff",
	} {
		p.ExternalUrls = []string{raw}
		if _, err := a.Bind(ctx, in); err == nil {
			t.Fatalf("accepted unsafe external URL %q", raw)
		}
	}
}

func TestApprovalRejectsBlockedArtifact(t *testing.T) {
	a, keys, in, clk := approvalFixture(t)
	ctx := t.Context()
	id, err := a.IDs.ForSession("art", in.SessionID)
	must(t, err)
	must(t, a.Artifacts.Create(ctx, &artifact.Meta{ID: id, SessionID: in.SessionID}))
	in.Projection.ArtifactRefs = []string{artifact.URI(id)}
	proof, err := a.Sign(ctx, keys, in, time.Minute)
	must(t, err)
	must(t, a.Artifacts.BlockSession(ctx, in.SessionID, clk.Now()))
	if _, err := a.Bind(ctx, in); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("blocked artifact binding: %v", err)
	}
	if _, err := a.VerifyDispatch(ctx, keys, proof.Token, in); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("blocked artifact dispatch: %v", err)
	}
}

func TestApprovalConsumption(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		a, r, in, c := approvalFixture(t)
		ctx := t.Context()
		ledger := effect.NewLedger(memstore.New(memstore.Options{Now: c.Now}).CoreStores().Effects, c, nil)
		binding, err := a.Bind(ctx, in)
		must(t, err)
		proof, err := a.Sign(ctx, r, in, time.Minute)
		must(t, err)
		e := effect.Effect{Key: in.Key, ExecID: "exec", AdapterID: "adapter", CapabilityID: in.CapabilityID,
			CapabilityVersion: in.CapabilityVersion, Recipient: in.Recipient, Resource: in.Resource,
			DispatchStage: effect.AwaitingApproval, ParamsSHA256: binding.ParamsSHA256, ProjectionSHA256: binding.ProjectionSHA256,
			ReconcileUntil: c.Now().Add(time.Minute)}
		if keyed {
			e.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
			e.IdempotencyWindowSeconds = 20
		}
		_, err = ledger.Create(ctx, e)
		must(t, err)
		approve, err := a.VerifyApproval(ctx, r, proof.Token, in)
		must(t, err)
		ready, err := ledger.Approve(ctx, e.Key, approve)
		must(t, err)
		must(t, effect.CheckApprovalLifetime(ready, in.Domain, r, c.Now()))
		if err := effect.CheckDispatchApproval(ready, in.Domain, r); !errors.Is(err, effect.ErrInvalid) {
			t.Fatalf("checked unsent approval as dispatched: %v", err)
		}
		if _, err := ledger.MarkDispatchStarted(ctx, e.Key, effect.Dispatch{Proof: approve}); err == nil {
			t.Fatal("approval-stage proof used to dispatch")
		}
		dispatch, err := a.VerifyDispatch(ctx, r, proof.Token, in)
		must(t, err)
		sent, err := ledger.MarkDispatchStarted(ctx, e.Key, effect.Dispatch{Proof: dispatch})
		must(t, err)
		must(t, effect.CheckDispatchApproval(sent, in.Domain, r))
		sent.ApprovalProofID += "-other"
		if err := effect.CheckDispatchApproval(sent, in.Domain, r); !errors.Is(err, effect.ErrInvalid) {
			t.Fatalf("accepted different approval ID: %v", err)
		}
		execute, err := a.VerifyExecution(ctx, r, proof.Token, in)
		must(t, err)
		must(t, ledger.ConsumeApproval(ctx, e.Key, execute))
		if err := ledger.ConsumeApproval(ctx, e.Key, execute); !errors.Is(err, effect.ErrReplay) {
			t.Fatalf("duplicate first delivery = %v", err)
		}
		if keyed {
			rows, err := ledger.ClaimDueReconciles(ctx, time.Second, 1)
			must(t, err)
			if len(rows) != 1 {
				t.Fatal("missing retry claim")
			}
			_, err = ledger.MarkDispatchStarted(ctx, e.Key, effect.Dispatch{Claim: rows[0].ReconcileClaim, Proof: dispatch})
			must(t, err)
			must(t, ledger.ConsumeApproval(ctx, e.Key, execute))
		}
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type deletionDuringWrite struct {
	lifecycle.Deletions
	cancel context.CancelFunc
	at     time.Time
	gets   int
}

func (d *deletionDuringWrite) Get(ctx context.Context, sid string) (*lifecycle.Tombstone, error) {
	d.gets++
	if d.gets == 2 {
		d.cancel()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		_, err := d.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl", Reason: lifecycle.ReasonErasure, RequestedAt: d.at})
		if err != nil {
			return nil, err
		}
	}
	return d.Deletions.Get(ctx, sid)
}

func TestWriteRecheckSurvivesCancellation(t *testing.T) {
	a, _, in, c := approvalFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ms := memstore.New(memstore.Options{Now: c.Now}).CoreStores()
	d := &deletionDuringWrite{Deletions: ms.Deletions, cancel: cancel, at: c.Now()}
	s := effect.NewLedger(ms.Effects, c, d)
	binding, err := a.Bind(ctx, in)
	must(t, err)
	e := effect.Effect{Key: in.Key, ExecID: "exec", AdapterID: "adapter", CapabilityID: in.CapabilityID,
		CapabilityVersion: in.CapabilityVersion, Recipient: in.Recipient, Resource: in.Resource,
		DispatchStage: effect.Ready, ParamsSHA256: binding.ParamsSHA256, ProjectionSHA256: binding.ProjectionSHA256,
		ReconcileUntil: c.Now().Add(time.Minute)}
	if _, err := s.Create(ctx, e); !errors.Is(err, effect.ErrDeleted) {
		t.Fatalf("write raced with deletion: %v", err)
	}
	if _, err := s.Get(t.Context(), e.Key); !errors.Is(err, effect.ErrNotFound) {
		t.Fatalf("write survived deletion: %v", err)
	}
}
