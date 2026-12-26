package nodesdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

type testAuthority struct {
	now                    time.Time
	checks, calls          int
	deny, offline, advance bool
	AtomicLedger
}

func (a *testAuthority) VerifyApprovalProof(token, domain string, b adapter.ApprovalProofBinding) (adapter.TokenLifetime, error) {
	if token != "approved" || domain != "bl" || b.Audience != "node" {
		return adapter.TokenLifetime{}, adapter.ErrInvalidToken
	}
	return adapter.TokenLifetime{JTI: "approval", ExpiresAt: a.now.Add(time.Minute)}, nil
}

func (a *testAuthority) VerifyExecutionProof(token, domain string, b adapter.ExecutionProofBinding) (adapter.TokenLifetime, error) {
	if token != "proof" || domain != "bl" || b.ReceiverID != "pc" || b.ApprovalJTI != "approval" {
		return adapter.TokenLifetime{}, adapter.ErrInvalidToken
	}
	return adapter.TokenLifetime{JTI: "exec", ExpiresAt: a.now.Add(time.Second * 30)}, nil
}

func (a *testAuthority) CheckExecution(_ context.Context, r *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	a.checks++
	if a.offline {
		return nil, context.Canceled
	}
	return &v2.ExecutionCheckResponse{RequestId: r.RequestId, Authorized: !a.deny, ValidUntil: timestamppb.New(a.now.Add(time.Second))}, nil
}

func (a *testAuthority) ClaimStarted(id string, r *Record) (bool, *Record, error) {
	if a.advance && r.State == StateStarted {
		a.now = a.now.Add(time.Second)
	}
	return a.AtomicLedger.ClaimStarted(id, r)
}

func setupControlled(t *testing.T, idempotent bool) (*Executor, *testAuthority, *v2.ControlledInvoke) {
	t.Helper()
	a := &testAuthority{now: time.Unix(1800000000, 0), AtomicLedger: NewMemLedger()}
	e := NewExecutor(a, Capability{Spec: &v2.CapabilitySpec{Name: "send", Risk: v2.Risk_RISK_HIGH, Idempotent: idempotent},
		Handler: func(ctx context.Context, raw string) ([]*v2.ContentBlock, error) {
			a.calls++
			inv := Invocation(ctx)
			r, err := a.Get(inv.CallId)
			if err != nil || r.State != StateStarted || r.ExecutionJTI != "exec" || r.ApprovalJTI != "approval" || r.CommandBindingSHA256 == "" || r.FirstStartedAt.IsZero() || inv.SessionId != "s" || inv.ExecId != "r" || raw != "{}" || a.checks != 1 {
				t.Fatal(inv, r, err)
			}
			return nil, nil
		}})
	e.Now = func() time.Time { return a.now }
	e.SetControlled(ControlledConfig{Domain: "bl", NodeID: "pc", Verifier: a, Checker: a})
	raw := []byte("{}")
	sha, err := jcs.ParamsSHA256(raw)
	if err != nil {
		t.Fatal(err)
	}
	projection := &v2.SafetyProjection{Recipient: "pc", PayloadSha256: sha}
	dig, err := adapter.ComputeDigestBinding(adapter.CommandInput{SessionID: "s", EffectID: "e", CapabilityID: "send", Recipient: "pc", ParamsJSON: raw, Projection: projection})
	if err != nil {
		t.Fatal(err)
	}
	d := &v2.ControlledDispatch{ProtocolVersion: 1,
		Request:       &v2.DispatchRequest{EffectId: "e", DispatchEpoch: 1, DeliveryNo: 2, CapabilityId: "send", CapabilityVersion: "1", ParamsSha256: sha, Deadline: timestamppb.New(a.now.Add(time.Minute))},
		Command:       &v2.BoundCommand{SessionId: "s", ExecId: "r", BusinessLine: "bl", EndUser: "u", AdapterId: "node", ReceiverId: "pc", Recipient: "pc", Resource: "file", Operation: "send", CanonicalizerVersion: "jcs", PolicyVersion: "p", ProjectionSha256: dig.ProjectionSHA256, Payload: &v2.BoundCommand_Json{Json: &v2.JsonCommand{ParamsJson: raw, SafetyProjection: projection}}},
		Authorization: &v2.Authorization{ExecutionProof: "proof", Approval: &v2.Authorization_Approved{Approved: &v2.ApprovedExecution{Approver: "user", ApprovalProof: "approved"}}}}
	return e, a, &v2.ControlledInvoke{CallId: "effcall:s:e", Dispatch: d}
}

func TestControlledReceipt(t *testing.T) {
	e, a, ci := setupControlled(t, false)
	res, err := e.ExecuteControlled(t.Context(), ci)
	want := &v2.DispatchReceiptBinding{EffectId: "e", DispatchEpoch: 1, DeliveryNo: 2, ParamsSha256: ci.Dispatch.Request.ParamsSha256, ExecutionJti: "exec"}
	if err != nil || !proto.Equal(res.GetDispatchBinding(), want) || res.GetOutcomeKnowledge() != v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
		t.Fatal(res, err)
	}
	res.DispatchBinding.EffectId = "mutated"
	a.now = a.now.Add(time.Hour)
	a.offline = true
	ci.Dispatch.Request.DeliveryNo++
	got, err := e.ExecuteControlled(t.Context(), ci)
	if err != nil || !proto.Equal(got.GetDispatchBinding(), want) || a.checks != 1 || a.calls != 1 {
		t.Fatal(got, err)
	}
	for _, change := range []func(*v2.ControlledDispatch){
		func(d *v2.ControlledDispatch) { d.Command.SessionId = "other" },
		func(d *v2.ControlledDispatch) { d.Request.EffectId = "other" },
		func(d *v2.ControlledDispatch) { d.Command.Resource = "other" },
		func(d *v2.ControlledDispatch) { d.Command.GetJson().ParamsJson = []byte("[]") },
		func(d *v2.ControlledDispatch) { d.Authorization = nil },
	} {
		bad := proto.CloneOf(ci)
		change(bad.Dispatch)
		if got, err := e.ExecuteControlled(t.Context(), bad); got != nil || !errors.Is(err, ErrControlledRejected) {
			t.Fatal(got, err)
		}
	}
	if got, err := e.Execute(t.Context(), &v2.Invoke{CallId: ci.CallId}); got != nil || !errors.Is(err, ErrControlledRejected) {
		t.Fatal(got, err)
	}
}

func TestControlledRejections(t *testing.T) {
	for _, name := range []string{"invalid", "tampered", "exempt", "proof", "approval", "expired", "deny", "offline", "binding", "missing"} {
		t.Run(name, func(t *testing.T) {
			e, a, ci := setupControlled(t, true)
			prior := &Record{State: StateStarted, SessionID: "s", EffectID: "e", ExecutionJTI: "prior", CommandBindingSHA256: controlledBindingSHA256(ci.Dispatch)}
			if err := a.Put(ci.CallId, prior); err != nil {
				t.Fatal(err)
			}
			d := ci.Dispatch
			switch name {
			case "invalid":
				d.Request.DeliveryNo = 0
			case "tampered":
				d.Command.GetJson().ParamsJson = []byte("[]")
			case "exempt":
				d.Authorization.Approval = &v2.Authorization_Exempt{Exempt: &v2.ExemptExecution{}}
			case "proof":
				d.Authorization.ExecutionProof = "bad"
			case "approval":
				d.Authorization.GetApproved().ApprovalProof = "bad"
			case "expired":
				a.now = d.Request.Deadline.AsTime()
			case "deny":
				a.deny = true
			case "offline":
				a.offline = true
			case "binding":
				d.Command.Resource = "other"
			case "missing":
				d.Command.Operation = "missing"
			}
			if got, err := e.ExecuteControlled(t.Context(), ci); got != nil || !errors.Is(err, ErrControlledRejected) {
				t.Fatal(got, err)
			}
			if r, err := a.Get(ci.CallId); err != nil || *r != *prior || a.calls != 0 {
				t.Fatal(r, err)
			}
			if name != "deny" && name != "offline" && a.checks != 0 {
				t.Fatal(a.checks)
			}
		})
	}
}

func TestControlledRecovery(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		started, keyed, expire bool
		want                   v2.OutcomeKnowledge
	}{
		{"expired-started", true, true, true, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN},
		{"expired-new", false, true, true, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED},
		{"non-idempotent", true, false, false, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN},
		{"retry", true, true, false, v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, a, ci := setupControlled(t, tc.keyed)
			first := a.now.Add(-time.Minute)
			if tc.started {
				if err := a.Put(ci.CallId, &Record{State: StateStarted, SessionID: "s", EffectID: ci.Dispatch.Request.EffectId, FirstStartedAt: first, CommandBindingSHA256: controlledBindingSHA256(ci.Dispatch)}); err != nil {
					t.Fatal(err)
				}
			}
			a.advance = tc.expire
			got, err := e.ExecuteControlled(t.Context(), ci)
			if err != nil || got.GetOutcomeKnowledge() != tc.want || got.GetDispatchBinding() == nil || a.checks != 1 || (a.calls != 0 && tc.name != "retry") {
				t.Fatal(got, a.calls, err)
			}
			r, err := a.Get(ci.CallId)
			if err != nil || r.State != StateDone || !proto.Equal(r.Result, got) || (tc.started && !r.FirstStartedAt.Equal(first)) {
				t.Fatal(r, err)
			}
		})
	}
	for _, tc := range []struct {
		name string
		rec  Record
	}{
		{"legacy-empty-binding", Record{State: StateStarted, SessionID: "s"}},
		{"missing-effect-id", Record{State: StateStarted, SessionID: "s", FirstStartedAt: time.Unix(10, 0)}},
		{"zero-first-started", Record{State: StateStarted, SessionID: "s", EffectID: "e"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, a, ci := setupControlled(t, true)
			if tc.name == "zero-first-started" {
				tc.rec.CommandBindingSHA256 = controlledBindingSHA256(ci.Dispatch)
			}
			if err := a.Put(ci.CallId, &tc.rec); err != nil {
				t.Fatal(err)
			}
			if got, err := e.ExecuteControlled(t.Context(), ci); got != nil || !errors.Is(err, ErrControlledRejected) || a.checks != 0 || a.calls != 0 {
				t.Fatalf("got=%v err=%v checks=%d calls=%d", got, err, a.checks, a.calls)
			}
		})
	}
}

func TestControlledLegacyPolicy(t *testing.T) {
	e, _, _ := setupControlled(t, false)
	cfg := &ControlledConfig{}
	c := NewClient(Config{Executor: e, Controlled: cfg})
	inv := &v2.Invoke{Capability: "send"}
	spec := e.caps["send"].Spec
	spec.ReadOnly = proto.Bool(true)
	if c.allowLegacy(inv) || !c.allowLegacy(&v2.Invoke{Capability: ForgetCapability}) {
		t.Fatal("legacy default")
	}
	cfg.AllowLegacyReadOnly = true
	if c.allowLegacy(inv) {
		t.Fatal("high risk")
	}
	spec.Risk = v2.Risk_RISK_LOW
	if !c.allowLegacy(inv) {
		t.Fatal("read-only")
	}
	spec.ReadOnly = nil
	if c.allowLegacy(inv) {
		t.Fatal("unspecified read-only")
	}
}

type keyTransport func(*http.Request) (*http.Response, error)

func (f keyTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestControlledKeysetRefresh(t *testing.T) {
	const endpoint = "https://trusted.example/keys"
	set := adapter.JWKS{Keys: []adapter.JWK{{Kty: "OKP", Crv: "Ed25519", Alg: "EdDSA", Use: "sig", KID: "worker", X: "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo", Purpose: adapter.PurposeExecutionProof, Domain: "bl"}}}
	fp, err := adapter.KeysetFingerprint(set)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	fetches := 0
	client := &http.Client{Transport: keyTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != endpoint {
			t.Fatal(r.URL)
		}
		fetches++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body))}, nil
	})}
	cfg := ControlledConfig{JWKS: adapter.NewJWKSVerifier(endpoint, client, nil, 0)}
	for range 2 {
		if err := cfg.checkKeyset(t.Context(), fp); err != nil {
			t.Fatal(err)
		}
	}
	if fetches != 1 {
		t.Fatal(fetches)
	}
	if err := cfg.checkKeyset(t.Context(), "https://untrusted.example"); !errors.Is(err, ErrControlledRejected) || fetches != 2 {
		t.Fatal(fetches, err)
	}
}

func TestControlledWSWaiters(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sent := make(chan string, 2)
	checks := &wsChecker{waiters: map[string]chan *v2.ExecutionCheckResponse{}, send: func(_ context.Context, m *v2.NodeMessage) error {
		sent <- m.GetExecutionCheck().GetRequestId()
		return nil
	}}
	done := make(chan error, 2)
	for _, id := range []string{"a", "b"} {
		go func() {
			got, err := checks.CheckExecution(ctx, &v2.ExecutionCheckRequest{RequestId: id})
			if err == nil && got.GetRequestId() != id {
				err = errors.New("misrouted response")
			}
			done <- err
		}()
	}
	<-sent
	<-sent
	checks.resolve(&v2.ExecutionCheckResponse{RequestId: "other"})
	checks.resolve(&v2.ExecutionCheckResponse{RequestId: "b"})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("waiter leaked on disconnect")
	}
	if len(checks.waiters) != 0 {
		t.Fatal("pending waiters")
	}
}

type lostClaim struct {
	AtomicLedger
	done bool
}

func (l lostClaim) ClaimStarted(id string, r *Record) (bool, *Record, error) {
	current := *r
	if l.done {
		current.State = StateDone
		current.Result = &v2.InvokeResult{CallId: id, DispatchBinding: &v2.DispatchReceiptBinding{EffectId: r.EffectID, ExecutionJti: "winner"}}
	}
	return false, &current, nil
}

func TestControlledLostClaim(t *testing.T) {
	for _, done := range []bool{false, true} {
		exec, a, call := setupControlled(t, true)
		exec.ledger = lostClaim{AtomicLedger: a, done: done}
		res, err := exec.ExecuteControlled(t.Context(), call)
		if a.calls != 0 || a.checks != 1 {
			t.Fatal(a.calls, a.checks)
		}
		if done {
			if err != nil || res.GetDispatchBinding().GetExecutionJti() != "winner" {
				t.Fatal(res, err)
			}
		} else if res != nil || !errors.Is(err, ErrControlledRejected) {
			t.Fatal(res, err)
		}
	}
}
