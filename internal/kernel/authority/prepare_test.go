package authority_test

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestResolvingPreparedAdapterDoesNotDiscloseParameters(t *testing.T) {
	ctx := t.Context()
	base := func(prep effect.Preparer) authority.AdapterRegistration {
		return authority.AdapterRegistration{
			AdapterID:     "billing",
			ReceiverID:    "billing:main",
			BusinessLine:  "bl",
			TargetID:      "tgt",
			TargetVersion: "v1",
			Recipient:     "billing-svc",
			Resource:      "invoice",
			PolicyVersion: "p1",
			Risk:          v1.Risk_RISK_HIGH,
			ApprovalMode:  authority.ApprovalModeAlways,
			Preparer:      prep,
			Spec: &v1.AdapterCapabilitySpec{
				CapabilityId:             "charge",
				CapabilityVersion:        "1",
				CanonicalizerVersion:     "jcs",
				IdempotencyMode:          v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
				IdempotencyWindowSeconds: 60,
				ReconcileMode:            v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
				CancelMode:               v1.CancelMode_CANCEL_MODE_NONE,
				RequiresPrepare:          true,
			},
		}
	}
	if _, err := authority.NewStaticAdapterCatalog(base(nil)); !errors.Is(err, authority.ErrInvalidAdapterRegistration) {
		t.Fatalf("expected error without Preparer, got %v", err)
	}
	withParams := base(func(context.Context, *v1.PrepareRequest) (*v1.PrepareResponse, error) {
		return &v1.PrepareResponse{}, nil
	})
	withParams.ApprovalParams = []string{"amount"}
	if _, err := authority.NewStaticAdapterCatalog(withParams); !errors.Is(err, authority.ErrInvalidAdapterRegistration) {
		t.Fatalf("expected error with raw ApprovalParams on RequiresPrepare, got %v", err)
	}

	called := false
	cat, err := authority.NewStaticAdapterCatalog(base(func(context.Context, *v1.PrepareRequest) (*v1.PrepareResponse, error) {
		called = true
		return nil, errors.New("unexpected prepare during resolution")
	}))
	if err != nil {
		t.Fatal(err)
	}
	r := &authority.Resolver{
		Clock:          clock.Real{},
		AdapterCatalog: cat,
		CurrentScope: func(context.Context, *session.State) (policy.CapabilityScope, error) {
			return policy.CapabilityScope{}, nil
		},
	}
	st := &session.State{
		SessionID: "ses_v1_000_000_s1",
		Created:   &v1.SessionCreated{BusinessLine: "bl"},
		Target:    &v1.TargetRef{TargetId: "tgt", Version: "v1"},
	}
	intent := &v1.EffectIntent{
		IntentId:          "eff_v1_000_000_e1",
		Kind:              v1.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId:      "charge",
		CapabilityVersion: "1",
		Recipient:         "billing-svc",
		Resource:          "invoice",
		ParamsJson:        []byte(`{"amount":10}`),
	}
	pol, err := r.ResolveEffect(ctx, st, intent)
	if err != nil {
		t.Fatal(err)
	}
	if called || pol.Preparer == nil || !pol.Capability.GetRequiresPrepare() {
		t.Fatalf("catalog resolution invoked or lost preparer, called=%t", called)
	}
	if _, err := r.TightenEffectPolicy(pol, service.EffectPolicy{Preparer: pol.Preparer}); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("override must not replace the trusted preparer: %v", err)
	}
}

func TestRequiresPrepareReconcileReconstruction(t *testing.T) {
	ctx := t.Context()
	proj := &v1.SafetyProjection{Recipient: "billing-svc", PayloadSha256: "abc", Texts: []string{"charge $10"}}
	projRaw, err := proto.Marshal(proj)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	cat, err := authority.NewStaticAdapterCatalog(authority.AdapterRegistration{
		AdapterID: "billing", ReceiverID: "billing:main", BusinessLine: "bl",
		TargetID: "tgt", TargetVersion: "v1", Recipient: "billing-svc", Resource: "invoice",
		PolicyVersion: "p1", Risk: v1.Risk_RISK_HIGH, ApprovalMode: authority.ApprovalModeAlways,
		Preparer: func(context.Context, *v1.PrepareRequest) (*v1.PrepareResponse, error) {
			called = true
			return nil, errors.New("must not be called on retry recheck")
		},
		Spec: &v1.AdapterCapabilitySpec{
			CapabilityId: "charge", CapabilityVersion: "1", CanonicalizerVersion: "jcs",
			IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY, IdempotencyWindowSeconds: 60,
			ReconcileMode: v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID, CancelMode: v1.CancelMode_CANCEL_MODE_NONE,
			RequiresPrepare: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sid, eid := "ses_v1_000_000_s1", "eff_v1_000_000_e1"
	r := &authority.Resolver{
		Clock:          clock.Real{},
		AdapterCatalog: cat,
		Effects: stubEffects{row: effect.Effect{
			Key: effect.Key{SessionID: sid, EffectID: eid}, AdapterID: "billing",
			CapabilityID: "charge", CapabilityVersion: "1", Recipient: "billing-svc", Resource: "invoice",
			DispatchStage: effect.DispatchStarted, PreparedCommand: `{"amount":10}`,
			DisplayManifestJCS: `{"amount":10}`, ResourceVersion: "rev2", SafetyProjectionProto: string(projRaw),
		}},
		CurrentScope: func(context.Context, *session.State) (policy.CapabilityScope, error) {
			return policy.CapabilityScope{}, nil
		},
	}
	st := &session.State{
		SessionID: sid, Created: &v1.SessionCreated{BusinessLine: "bl"},
		Target: &v1.TargetRef{TargetId: "tgt", Version: "v1"}, EffectStates: session.NewEffectIndex(map[string]session.EffectTrack{eid: {Dispatched: true}}),
	}
	pol, err := r.ResolveEffect(ctx, st, &v1.EffectIntent{
		IntentId: eid, Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "charge", CapabilityVersion: "1", Recipient: "billing-svc", Resource: "invoice",
	})
	if err != nil {
		t.Fatal(err)
	}
	row, err := r.Effects.Get(ctx, effect.Key{SessionID: sid, EffectID: eid})
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil || called || !pol.Capability.GetRequiresPrepare() || cmd.Prepared.GetResourceVersion() != "rev2" ||
		!proto.Equal(cmd.Prepared.GetSafetyProjection(), proj) {
		t.Fatalf("reconstruction failed, called=%t err=%v", called, err)
	}
}

type stubEffects struct {
	effect.Effects
	row effect.Effect
}

func (s stubEffects) Get(context.Context, effect.Key) (effect.Effect, error) { return s.row, nil }
