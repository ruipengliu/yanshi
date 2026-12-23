package a2a

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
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

type testAuthority struct {
	clk    *clock.Fake
	checks int
}

func (a *testAuthority) VerifyApprovalProof(string, string, adapter.ApprovalProofBinding) (adapter.TokenLifetime, error) {
	return adapter.TokenLifetime{JTI: "approval", ExpiresAt: a.clk.Now().Add(time.Minute)}, nil
}

func (a *testAuthority) VerifyExecutionProof(string, string, adapter.ExecutionProofBinding) (adapter.TokenLifetime, error) {
	return adapter.TokenLifetime{JTI: "execution", ExpiresAt: a.clk.Now().Add(time.Minute)}, nil
}

func (a *testAuthority) CheckExecution(_ context.Context, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	a.checks++
	return &v2.ExecutionCheckResponse{RequestId: req.RequestId, Authorized: true, RevocationEpoch: 1, ValidUntil: timestamppb.New(a.clk.Now().Add(time.Second))}, nil
}

type slowClaimStore struct {
	MemStore
	clk *clock.Fake
}

func (s *slowClaimStore) Claim(ctx context.Context, c Claim) (Claim, bool, error) {
	s.clk.Advance(time.Second)
	return s.MemStore.Claim(ctx, c)
}

type testTransport func(*http.Request) (*http.Response, error)

func (f testTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDispatchControlledObservations(t *testing.T) {
	clk := clock.NewFake(time.Unix(100, 0))
	auth := &testAuthority{clk: clk}
	store := &slowClaimStore{clk: clk}
	reg := Registration{Endpoint: "https://peer.invalid", Protocol: ProtocolVersion, ReceiverID: "a2a:agent", Recipient: "agent", Resource: "reserve", BusinessLines: []string{"biz"},
		Spec: &v2.AdapterCapabilitySpec{CapabilityId: "travel", CapabilityVersion: "v1", CanonicalizerVersion: "jcs", IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE, ReconcileMode: v2.ReconcileMode_RECONCILE_MODE_NONE, CancelMode: v2.CancelMode_CANCEL_MODE_NONE}}
	client := &http.Client{Transport: testTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("拒绝的命令触发了对外请求")
		return nil, nil
	})}
	a, err := New([]Registration{reg}, store, ControlledConfig{Verifier: auth, Checker: auth}, clk, client)
	if err != nil {
		t.Fatal(err)
	}
	_, params, projection, err := project([]byte(`{"task":"reserve"}`), reg.Recipient)
	if err != nil {
		t.Fatal(err)
	}
	hashes, err := adapter.ComputeDigestBinding(adapter.CommandInput{SessionID: "session", EffectID: "effect", CapabilityID: reg.Spec.CapabilityId, Recipient: reg.Recipient, ParamsJSON: params, Projection: projection})
	if err != nil {
		t.Fatal(err)
	}
	d := &v2.ControlledDispatch{ProtocolVersion: 1,
		Request: &v2.DispatchRequest{EffectId: "effect", DeliveryNo: 1, DispatchEpoch: 1, CapabilityId: reg.Spec.CapabilityId, CapabilityVersion: "v1", Deadline: timestamppb.New(clk.Now().Add(time.Minute)), ParamsSha256: hashes.ParamsSHA256},
		Command: &v2.BoundCommand{SessionId: "session", ExecId: "exec", BusinessLine: "biz", EndUser: "user", AdapterId: AdapterID, ReceiverId: reg.ReceiverID, Recipient: reg.Recipient, Resource: reg.Resource, Operation: "reserve", CanonicalizerVersion: "jcs", PolicyVersion: "v1", ProjectionSha256: hashes.ProjectionSHA256,
			Payload: &v2.BoundCommand_Json{Json: &v2.JsonCommand{ParamsJson: params, SafetyProjection: projection}}},
		Authorization: &v2.Authorization{ExecutionProof: "execution", RevocationEpoch: 1, Approval: &v2.Authorization_Approved{Approved: &v2.ApprovedExecution{ApprovalProof: "approval", Approver: "user"}}}}
	for _, tc := range []struct {
		name   string
		change func(*v2.BoundCommand)
		want   error
	}{
		{"receiver", func(c *v2.BoundCommand) { c.ReceiverId = "other" }, adapter.ErrInvalidBinding},
		{"resource", func(c *v2.BoundCommand) { c.Resource = "other" }, adapter.ErrInvalidBinding},
		{"business line", func(c *v2.BoundCommand) { c.BusinessLine = "other" }, adapter.ErrInvalidBinding},
		{"projection", func(c *v2.BoundCommand) { c.GetJson().SafetyProjection.Texts[0] = "other" }, adapter.ErrInvalidBinding},
		{"prepared", func(c *v2.BoundCommand) {
			c.Payload = &v2.BoundCommand_Prepared{Prepared: &v2.PrepareResponse{ImmutableCommand: params, DisplayManifestJcs: params, ResourceVersion: "v1", SafetyProjection: projection}}
		}, effect.ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := proto.CloneOf(d)
			tc.change(bad.Command)
			if err := v2.ValidateControlledDispatch(bad); err != nil {
				t.Fatal(err)
			}
			if _, err := a.DispatchControlledObservations(t.Context(), bad); !errors.Is(err, tc.want) || auth.checks != 0 {
				t.Fatalf("err=%v checks=%d", err, auth.checks)
			}
		})
	}
	t.Run("expires during claim", func(t *testing.T) {
		if _, err := a.DispatchControlledObservations(t.Context(), d); !errors.Is(err, adapter.ErrExecutionDenied) || auth.checks != 1 {
			t.Fatalf("err=%v checks=%d", err, auth.checks)
		}
		if _, err := store.Get(t.Context(), "effect", clk.Now()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRemoteTraceAndUnauthorized(t *testing.T) {
	const header = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
	tc, ok := tracing.ParseTraceparent(header)
	if !ok {
		t.Fatal("invalid traceparent")
	}
	client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("traceparent") != header {
			t.Error("未注入 traceparent")
		}
		w := httptest.NewRecorder()
		Handler{Token: "expected"}.ServeHTTP(w, r)
		if w.Header().Get("Cache-Control") != "no-store" {
			t.Error("鉴权失败响应缺少 no-store")
		}
		return w.Result(), nil
	})}
	remote, err := NewRemote("https://adapter.invalid", "wrong", client)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := remote.Specs(tracing.ContextWithTraceContext(t.Context(), tc)); !errors.Is(err, adapter.ErrInvalidToken) {
		t.Fatal(err)
	}
}
