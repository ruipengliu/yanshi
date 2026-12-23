package a2a

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

func TestControlledRegistration(t *testing.T) {
	clk := clock.NewFake(time.Unix(100, 0))
	verifier, err := adapter.NewStaticVerifier(clk.Now, 0)
	if err != nil {
		t.Fatal(err)
	}
	checker, err := adapter.NewHTTPExecutionChecker("https://gateway.invalid", "internal", nil)
	if err != nil {
		t.Fatal(err)
	}
	config := ControlledConfig{Verifier: verifier, Checker: checker}
	first := Registration{Endpoint: "https://peer.invalid", Protocol: ProtocolVersion, Recipient: "agent", Resource: "reserve", BusinessLines: []string{"biz"},
		Spec: &v2.AdapterCapabilitySpec{CapabilityId: "travel", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
			IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE, ReconcileMode: v2.ReconcileMode_RECONCILE_MODE_NONE,
			CancelMode: v2.CancelMode_CANCEL_MODE_NONE, OptionalMeta: map[string]string{"endpoint": "private"}}}
	for _, change := range []func(*Registration){
		func(r *Registration) { r.ReceiverID = " \t" },
		func(r *Registration) { r.BusinessLines = []string{""} },
		func(r *Registration) { r.BusinessLines = []string{" "} },
		func(r *Registration) { r.BusinessLines = []string{"biz", "biz"} },
		func(r *Registration) { r.Spec.IdempotencyMode = 0 },
		func(r *Registration) { r.Spec.ReconcileMode = 0 },
		func(r *Registration) { r.Spec.CancelMode = 0 },
		func(r *Registration) { r.Spec.RequiresPrepare = true },
	} {
		r := first
		r.Spec = proto.CloneOf(first.Spec)
		change(&r)
		if _, err := New([]Registration{r}, &MemStore{}, config, clk, nil); !errors.Is(err, effect.ErrInvalid) {
			t.Fatalf("invalid registration: %v", err)
		}
	}
	for _, bad := range []ControlledConfig{
		{Verifier: verifier}, {Checker: checker}, {Verifier: struct{ adapter.ProofVerifier }{verifier}, Checker: checker},
	} {
		if _, err := New([]Registration{first}, &MemStore{}, bad, clk, nil); !errors.Is(err, effect.ErrInvalid) {
			t.Fatalf("incomplete guard: %v", err)
		}
	}
	second := first
	second.Spec = proto.CloneOf(first.Spec)
	second.Spec.CapabilityVersion = "v2"
	second.ReceiverID = "custom"
	a, err := New([]Registration{second, first}, &MemStore{}, config, clk, nil)
	if err != nil {
		t.Fatal(err)
	}
	first.BusinessLines[0] = "other"
	for range 2 {
		ds, err := a.Descriptors(t.Context())
		if err != nil || len(ds) != 2 || ds[0].ReceiverID != "a2a:agent" || ds[1].ReceiverID != "custom" ||
			ds[0].BusinessLines[0] != "biz" || ds[0].Spec.CapabilityVersion != "v1" || len(ds[0].Spec.OptionalMeta) > 0 {
			t.Fatalf("unexpected descriptors: %v", err)
		}
		ds[0].BusinessLines[0] = "bad"
		ds[0].Spec.CapabilityVersion = "bad"
	}
}

func TestDeliveryClaimKeepsFirstWindow(t *testing.T) {
	clk := clock.NewFake(time.Unix(100, 0))
	store := &MemStore{}
	claim := func(n uint64, jti string) error {
		c := deliveryClaim{a: &Adapter{store: store, clock: clk}, peer: peer{window: 20 * time.Second}, delivery: n, deadline: clk.Now().Add(time.Hour)}
		_, err := c.Claim(t.Context(), "effect", jti, v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY)
		return err
	}
	if err := claim(1, "approval"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(6 * time.Second)
	if err := claim(1, "approval"); !errors.Is(err, adapter.ErrReplayConflict) {
		t.Fatal("accepted repeated initial delivery")
	}
	if err := claim(2, "different"); !errors.Is(err, adapter.ErrReplayConflict) {
		t.Fatal("accepted different approval")
	}
	if err := claim(2, "approval"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(14 * time.Second)
	if err := claim(2, "approval"); !errors.Is(err, adapter.ErrDispatchDeadline) {
		t.Fatalf("extended first window: %v", err)
	}
}
