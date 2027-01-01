package adapter_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

type checkFunc func(*v1.ExecutionCheckRequest) (*v1.ExecutionCheckResponse, error)

func (f checkFunc) CheckExecution(_ context.Context, req *v1.ExecutionCheckRequest) (*v1.ExecutionCheckResponse, error) {
	return f(req)
}

type controlledFixture struct {
	now            time.Time
	d              *v1.ControlledDispatch
	expected       adapter.ControlledExpectation
	guard          adapter.ProofGuard
	keys           adapter.JWKS
	priv           ed25519.PrivateKey
	binding        adapter.ExecutionProofBinding
	approval       adapter.ApprovalProofBinding
	header, claims map[string]any
	checks         int
}

func encodeJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func (f *controlledFixture) sign(header, claims []byte) string {
	enc := base64.RawURLEncoding.EncodeToString
	input := enc(header) + "." + enc(claims)
	return input + "." + enc(ed25519.Sign(f.priv, []byte(input)))
}

func (f *controlledFixture) issue(t *testing.T, no uint64) {
	f.d.Request.DeliveryNo = no
	f.binding.DeliveryNo = no
	f.claims["delivery_no"] = no
	f.claims["jti"] = "exec-" + strconv.FormatUint(no, 10)
	f.d.Authorization.ExecutionProof = f.sign(encodeJSON(t, f.header), encodeJSON(t, f.claims))
}

func newControlled(t *testing.T, prepared, approved bool) *controlledFixture {
	t.Helper()
	f := &controlledFixture{now: time.Unix(1800000000, 0)}
	key := func(kid, purpose string) ed25519.PrivateKey {
		pub, priv, err := ed25519.GenerateKey(nil)
		if err != nil {
			t.Fatal(err)
		}
		f.keys.Keys = append(f.keys.Keys, adapter.JWK{Kty: "OKP", Crv: "Ed25519", Alg: "EdDSA", Use: "sig", KID: kid,
			X: base64.RawURLEncoding.EncodeToString(pub), Domain: "prod", Purpose: purpose})
		return priv
	}
	f.priv = key("worker", adapter.PurposeExecutionProof)
	gateway := key("gateway", adapter.PurposeApprovalProof)
	static, err := adapter.NewVerifierFromJWKS(func() time.Time { return f.now }, 0, f.keys)
	if err != nil {
		t.Fatal(err)
	}
	f.expected = adapter.ControlledExpectation{Domain: "prod", Audience: "svc", AdapterID: "adapter", ReceiverID: "node", ExpectedOperation: "send", ExpectedRecipient: "target",
		PolicyVersion: "p", AllowedBusinessLines: []string{"line"}, Spec: &v1.AdapterCapabilitySpec{CapabilityId: "mail", CapabilityVersion: "1", CanonicalizerVersion: "jcs",
			RequiresPrepare: prepared, IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY}}
	r := &v1.DispatchRequest{EffectId: "effect", DispatchEpoch: 2, CapabilityId: "mail", CapabilityVersion: "1", Deadline: timestamppb.New(f.now.Add(45*time.Second + 7))}
	c := &v1.BoundCommand{SessionId: "session", ExecId: "exec", BusinessLine: "line", EndUser: "user", AdapterId: "adapter", ReceiverId: "node", Recipient: "target",
		Resource: "resource", Operation: "send", CanonicalizerVersion: "jcs", PolicyVersion: "p"}
	a := &v1.Authorization{RevocationEpoch: 3}
	f.d = &v1.ControlledDispatch{ProtocolVersion: 1, Request: r, Command: c, Authorization: a}
	raw := []byte(`{"x":1}`)
	payload, err := jcs.ParamsSHA256(raw)
	if err != nil {
		t.Fatal(err)
	}
	projection := &v1.SafetyProjection{Recipient: c.Recipient, PayloadSha256: payload}
	cmd := adapter.CommandInput{SessionID: c.SessionId, EffectID: r.EffectId, CapabilityID: r.CapabilityId, Recipient: c.Recipient, RequiresPrepare: prepared}
	if prepared {
		cmd.Prepared = &v1.PrepareResponse{ImmutableCommand: raw, DisplayManifestJcs: raw, ResourceVersion: "r1", SafetyProjection: projection}
		c.Payload = &v1.BoundCommand_Prepared{Prepared: cmd.Prepared}
	} else {
		cmd.ParamsJSON, cmd.Projection = raw, projection
		c.Payload = &v1.BoundCommand_Json{Json: &v1.JsonCommand{ParamsJson: raw, SafetyProjection: projection}}
	}
	digests, err := adapter.ComputeDigestBinding(cmd)
	if err != nil {
		t.Fatal(err)
	}
	r.ParamsSha256, c.ProjectionSha256 = digests.ParamsSHA256, digests.ProjectionSHA256
	jti := ""
	if approved {
		jti = "approval"
		f.approval = adapter.ApprovalProofBinding{Audience: "svc", EffectID: r.EffectId, CapabilityVersion: r.CapabilityVersion, Resource: c.Resource,
			ParamsSHA256: r.ParamsSha256, ProjectionSHA256: c.ProjectionSha256, Approver: "alice", RevocationEpoch: 3}
		proof := signTestProof(t, gateway, "gateway", "prod", f.approval, jti, f.now, f.now.Add(35*time.Second))
		a.Approval = &v1.Authorization_Approved{Approved: &v1.ApprovedExecution{ApprovalProof: proof, Approver: "alice"}}
	} else {
		a.Approval = &v1.Authorization_Exempt{Exempt: &v1.ExemptExecution{}}
	}
	labels, err := adapter.ComputeDataLabelsSHA256(nil)
	if err != nil {
		t.Fatal(err)
	}
	f.binding = adapter.ExecutionProofBinding{Audience: "svc", BusinessLine: "line", EndUser: "user", SessionID: "session", ExecID: "exec", EffectID: "effect",
		AdapterID: "adapter", ReceiverID: "node", Recipient: "target", Resource: "resource", Operation: "send", CapabilityID: "mail", CapabilityVersion: "1", CanonicalizerVersion: "jcs",
		ParamsSHA256: r.ParamsSha256, ProjectionSHA256: c.ProjectionSha256, PolicyVersion: "p", DataLabelsSHA256: labels, ApprovalJTI: jti, ProtocolVersion: 1,
		DispatchEpoch: 2, RevocationEpoch: 3, Deadline: r.Deadline.AsTime(), ApprovalRequired: approved}
	f.header = map[string]any{"kid": "worker", "alg": "EdDSA", "typ": "JWT"}
	f.claims = map[string]any{"purpose": "execution_proof", "domain": "prod", "iat": f.now.Unix(), "exp": f.now.Unix() + 30, "aud": "svc",
		"business_line": "line", "end_user": "user", "session_id": "session", "exec_id": "exec", "effect_id": "effect", "adapter_id": "adapter", "receiver_id": "node",
		"recipient": "target", "resource": "resource", "operation": "send", "capability_id": "mail", "capability_version": "1", "canonicalizer_version": "jcs",
		"params_sha256": r.ParamsSha256, "projection_sha256": c.ProjectionSha256, "policy_version": "p", "data_labels_sha256": labels, "approval_jti": jti,
		"protocol_version": 1, "dispatch_epoch": 2, "session_seq": 0, "revocation_epoch": 3, "deadline_seconds": r.Deadline.Seconds, "deadline_nanos": 7, "approval_required": approved}
	f.issue(t, 1)
	f.guard = adapter.ProofGuard{Now: func() time.Time { return f.now }, Verifier: static, Deduper: &adapter.MemDeduper{},
		Checker: checkFunc(func(req *v1.ExecutionCheckRequest) (*v1.ExecutionCheckResponse, error) {
			f.checks++
			id := f.expected.RequestID
			if id == "" {
				id = "chk:effect:" + strconv.FormatUint(r.DeliveryNo, 10)
			}
			if req.RequestId != id || req.ExecutionProof != a.ExecutionProof || req.DeliveryNo != r.DeliveryNo || req.DispatchEpoch != 2 || req.SessionId != "session" || req.EffectId != "effect" {
				t.Fatal("wrong online request")
			}
			return &v1.ExecutionCheckResponse{RequestId: id, Authorized: true, RevocationEpoch: 3, ValidUntil: timestamppb.New(f.now.Add(time.Minute))}, nil
		})}
	return f
}

func (f *controlledFixture) authorize(t *testing.T) (adapter.ControlledDecision, error) {
	return f.guard.AuthorizeControlled(t.Context(), f.d, f.expected)
}

func TestControlledDispatch(t *testing.T) {
	for _, tc := range []struct {
		name               string
		prepared, approved bool
	}{{"json", false, true}, {"exempt", false, false}, {"prepared", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newControlled(t, tc.prepared, tc.approved)
			if !tc.approved {
				f.guard.ExecutionVerifier = f.guard.Verifier.(adapter.ExecutionProofVerifier)
				f.guard.Verifier = nil
				f.expected.RequestID = "custom"
			}
			got, err := f.authorize(t)
			if err != nil || got.Replay || got.ExecutionJTI != "exec-1" || got.ApprovalJTI != f.binding.ApprovalJTI || got.RevocationEpoch != 3 || !got.ValidUntil.Equal(f.now.Add(2*time.Second)) {
				t.Fatal(got, err)
			}
			if _, err = f.authorize(t); !errors.Is(err, adapter.ErrReplayConflict) {
				t.Fatal("execution replay", err)
			}
			f.issue(t, 2)
			got, err = f.authorize(t)
			if err != nil || !got.Replay || f.checks != 3 {
				t.Fatal(got, err)
			}
		})
	}
	f := newControlled(t, false, true)
	f.expected.Spec.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_NONE
	if _, err := f.authorize(t); err != nil {
		t.Fatal(err)
	}
	f.issue(t, 2)
	if _, err := f.authorize(t); !errors.Is(err, adapter.ErrReplayConflict) {
		t.Fatal("non-idempotent approval replay", err)
	}
}

func TestControlledLocalRejection(t *testing.T) {
	for name, edit := range map[string]func(*controlledFixture){
		"no checker":       func(f *controlledFixture) { f.guard.Checker = nil },
		"negative window":  func(f *controlledFixture) { f.guard.MaxCheckWindow = -1 },
		"require approval": func(f *controlledFixture) { f.expected.RequireApproval = true },
		"operation":        func(f *controlledFixture) { f.expected.ExpectedOperation = "other" },
		"recipient":        func(f *controlledFixture) { f.expected.ExpectedRecipient = "other" },
		"line":             func(f *controlledFixture) { f.expected.AllowedBusinessLines = []string{"other"} },
		"policy":           func(f *controlledFixture) { f.expected.PolicyVersion = "other" },
		"version":          func(f *controlledFixture) { f.expected.Spec.CanonicalizerVersion = "other" },
		"prepare":          func(f *controlledFixture) { f.expected.Spec.RequiresPrepare = true },
		"mode":             func(f *controlledFixture) { f.expected.Spec.IdempotencyMode = 99 },
		"digest":           func(f *controlledFixture) { f.d.Request.ParamsSha256 = f.d.Command.ProjectionSha256 },
		"projection":       func(f *controlledFixture) { f.d.Command.GetJson().SafetyProjection.Texts = []string{"changed"} },
		"expired deadline": func(f *controlledFixture) { f.now = f.binding.Deadline },
		"labels":           func(f *controlledFixture) { f.d.Command.DataLabels = []string{"untrusted"} },
	} {
		t.Run(name, func(t *testing.T) {
			f := newControlled(t, false, false)
			edit(f)
			if _, err := f.authorize(t); err == nil || f.checks != 0 {
				t.Fatal("local rejection missing", err)
			}
		})
	}
	f := newControlled(t, false, true)
	f.claims["exp"] = f.now.Unix() + 36
	f.issue(t, 1)
	if _, err := f.authorize(t); err == nil || f.checks != 0 {
		t.Fatal("extended approval")
	}
}

func TestControlledOnlineRejectionDoesNotClaim(t *testing.T) {
	for _, name := range []string{"nil", "offline", "denied", "code", "id", "epoch", "expired", "missing", "invalid", "late"} {
		t.Run(name, func(t *testing.T) {
			f := newControlled(t, false, true)
			good := f.guard.Checker
			f.guard.Checker = checkFunc(func(req *v1.ExecutionCheckRequest) (*v1.ExecutionCheckResponse, error) {
				resp, _ := good.CheckExecution(t.Context(), req)
				switch name {
				case "nil":
					return nil, nil
				case "offline":
					return nil, errors.New("offline")
				case "denied":
					resp.Authorized = false
				case "code":
					resp.RejectionCode = "denied"
				case "id":
					resp.RequestId = "other"
				case "epoch":
					resp.RevocationEpoch++
				case "expired":
					resp.ValidUntil = timestamppb.New(f.now)
				case "missing":
					resp.ValidUntil = nil
				case "invalid":
					resp.ValidUntil.Nanos = -1
				case "late":
					f.now = f.now.Add(30 * time.Second)
				}
				return resp, nil
			})
			at := f.now
			if _, err := f.authorize(t); err == nil {
				t.Fatal("invalid authorization accepted")
			}
			f.now = at
			f.guard.Checker = good
			f.guard.MaxCheckWindow = time.Second
			got, err := f.authorize(t)
			if err != nil || got.Replay || !got.ValidUntil.Equal(at.Add(time.Second)) {
				t.Fatal(got, err)
			}
		})
	}
}

func TestStaticExecutionStrict(t *testing.T) {
	f := newControlled(t, false, false)
	verifier := f.guard.Verifier.(adapter.ExecutionProofVerifier)
	header, claims := encodeJSON(t, f.header), encodeJSON(t, f.claims)
	verify := func(token string) error {
		_, err := verifier.VerifyExecutionProof(token, "prod", f.binding)
		return err
	}
	if err := verify(f.d.Authorization.ExecutionProof); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{`"crit":[]`, `"b64":true`, `"kid":"worker"`, `"KID":"worker"`, `"typ":"JWT"`, `"extra":null`} {
		bad := append([]byte("{"+field+","), header[1:]...)
		if err := verify(f.sign(bad, claims)); !errors.Is(err, adapter.ErrInvalidToken) {
			t.Fatal(field, err)
		}
	}
	for _, bad := range [][]byte{
		append([]byte(`{"extra":1,`), claims[1:]...),
		append([]byte(`{"session_seq":0,`), claims[1:]...),
		append([]byte(`{"SESSION_SEQ":0,`), claims[1:]...),
		append(bytes.Clone(claims), '1'),
		bytes.ReplaceAll(claims, []byte(`"approval_required":false,`), nil),
		bytes.ReplaceAll(claims, []byte(`"session_seq":0`), []byte(`"session_seq":null`)),
		bytes.ReplaceAll(claims, []byte(`"deadline_nanos":7`), []byte(`"deadline_nanos":1000000000`)),
	} {
		if err := verify(f.sign(header, bad)); !errors.Is(err, adapter.ErrInvalidToken) {
			t.Fatal("bad claims accepted", err)
		}
	}
	if err := verify(f.d.Authorization.ExecutionProof + "\n"); !errors.Is(err, adapter.ErrInvalidToken) {
		t.Fatal(err)
	}
	f.now = f.now.Add(time.Minute)
	if err := verify(f.d.Authorization.ExecutionProof); !errors.Is(err, adapter.ErrExecutionExpired) {
		t.Fatal(err)
	}
	for field, value := range map[string]any{"iat": f.now.Unix() - 91, "exp": f.binding.Deadline.Unix() + 1, "purpose": "step_token"} {
		orig := f.claims[field]
		f.claims[field] = value
		if err := verify(f.sign(header, encodeJSON(t, f.claims))); !errors.Is(err, adapter.ErrInvalidToken) {
			t.Fatal(field, err)
		}
		f.claims[field] = orig
	}
}

type jwksTransport struct {
	calls  atomic.Int32
	body   []byte
	failed bool
}

func (s *jwksTransport) RoundTrip(*http.Request) (*http.Response, error) {
	s.calls.Add(1)
	if s.failed {
		return nil, errors.New("offline")
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(s.body))}, nil
}

func TestJWKSAgeAndRetirement(t *testing.T) {
	f := newControlled(t, false, true)
	endpoint := &jwksTransport{body: encodeJSON(t, f.keys)}
	v := adapter.NewJWKSVerifier("https://issuer.test/keys", &http.Client{Transport: endpoint}, f.guard.Now, 0)
	verify := func() error {
		_, err := v.VerifyExecutionProof(f.d.Authorization.ExecutionProof, "prod", f.binding)
		return err
	}
	approval := func() error {
		_, err := v.VerifyApprovalProof(f.d.Authorization.GetApproved().ApprovalProof, "prod", f.approval)
		return err
	}
	if v.KeysetSHA256() != "" {
		t.Fatal("unexpected snapshot")
	}
	if err := verify(); err != nil {
		t.Fatal(err)
	}
	fp := v.KeysetSHA256()
	if fp == "" || fp != f.guard.Verifier.(*adapter.StaticVerifier).KeysetSHA256() {
		t.Fatal("fingerprint mismatch")
	}
	v.SetExecutionProofMaxTTL(29 * time.Second)
	if err := verify(); !errors.Is(err, adapter.ErrInvalidToken) {
		t.Fatal("max TTL", err)
	}
	v.SetExecutionProofMaxTTL(0)
	if err := verify(); err != nil {
		t.Fatal(err)
	}
	v.SetMaxAge(time.Second)
	f.now = f.now.Add(time.Second)
	endpoint.failed = true
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := verify(); !errors.Is(err, adapter.ErrStaleJWKS) {
				t.Errorf("execution: %v", err)
			}
			if err := approval(); !errors.Is(err, adapter.ErrStaleJWKS) {
				t.Errorf("approval: %v", err)
			}
		}()
	}
	wg.Wait()
	if endpoint.calls.Load() != 2 {
		t.Fatal("refresh backoff", endpoint.calls.Load())
	}
	endpoint.failed = false
	endpoint.body = encodeJSON(t, adapter.JWKS{Keys: f.keys.Keys[1:]})
	f.now = f.now.Add(2 * time.Second)
	if err := verify(); !errors.Is(err, adapter.ErrInvalidToken) || v.KeysetSHA256() == fp {
		t.Fatal("retired key", err)
	}
	if err := approval(); err != nil {
		t.Fatal(err)
	}
	endpoint.body = encodeJSON(t, adapter.JWKS{Keys: []adapter.JWK{}})
	f.now = f.now.Add(time.Second)
	if err := approval(); !errors.Is(err, adapter.ErrInvalidToken) {
		t.Fatal("retired approval", err)
	}
	if endpoint.calls.Load() != 4 {
		t.Fatal(endpoint.calls.Load())
	}
}

func TestJWKSUnknownKeyAndDefaultAge(t *testing.T) {
	f := newControlled(t, false, true)
	endpoint := &jwksTransport{body: encodeJSON(t, adapter.JWKS{Keys: f.keys.Keys[1:]})}
	v := adapter.NewJWKSVerifier("https://issuer.test/keys", &http.Client{Transport: endpoint}, f.guard.Now, 0)
	verify := func() error {
		_, err := v.VerifyExecutionProof(f.d.Authorization.ExecutionProof, "prod", f.binding)
		return err
	}
	if err := verify(); !errors.Is(err, adapter.ErrInvalidToken) || endpoint.calls.Load() != 1 {
		t.Fatal(err)
	}
	endpoint.body = encodeJSON(t, f.keys)
	f.now = f.now.Add(3 * time.Second)
	if err := verify(); err != nil || endpoint.calls.Load() != 2 {
		t.Fatal(err)
	}
	fetched := f.now
	endpoint.failed = true
	f.now = fetched.Add(5*time.Minute - time.Nanosecond)
	if err := verify(); !errors.Is(err, adapter.ErrExecutionExpired) || endpoint.calls.Load() != 2 {
		t.Fatal(err)
	}
	f.now = fetched.Add(5 * time.Minute)
	if err := verify(); !errors.Is(err, adapter.ErrStaleJWKS) || endpoint.calls.Load() != 3 {
		t.Fatal(err)
	}
}
