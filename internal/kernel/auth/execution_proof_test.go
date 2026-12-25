package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

type ringTransport struct{ http.Handler }

func (rt ringTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	rt.ServeHTTP(w, req)
	return w.Result(), nil
}

type executionCheck struct{ epoch uint64 }

func (c executionCheck) CheckExecution(_ context.Context, r *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	return &v2.ExecutionCheckResponse{Authorized: true, RequestId: r.RequestId, RevocationEpoch: c.epoch, ValidUntil: timestamppb.New(t0.Add(time.Minute))}, nil
}

func executionVector(t *testing.T) ExecutionProofBinding {
	t.Helper()
	const big = 1 << 60
	labels, err := ComputeDataLabelsSHA256([]string{"a", "敏感"})
	if err != nil {
		t.Fatal(err)
	}
	return ExecutionProofBinding{
		Audience: "payments", BusinessLine: "line", EndUser: "user", SessionID: "session", ExecID: "exec", EffectID: "effect",
		AdapterID: "bank", ReceiverID: "receiver", Recipient: "recipient", Resource: "account", Operation: "pay",
		CapabilityID: "transfer", CapabilityVersion: "v1", CanonicalizerVersion: "jcs", PolicyVersion: "p1",
		ParamsSHA256: kernelDigest("{}"), ProjectionSHA256: kernelDigest("projection"), DataLabelsSHA256: labels,
		ApprovalJTI: "approval-jti", ApprovalRequired: true, ProtocolVersion: 1,
		DispatchEpoch: big + 1, DeliveryNo: big + 3, SessionSeq: big + 5, RevocationEpoch: big + 7,
		Deadline: t0.Add(time.Minute + 123456789*time.Nanosecond),
	}
}

func sdkSet(t *testing.T, set JWKS) adapter.JWKS {
	t.Helper()
	raw, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	var out adapter.JWKS
	if err = json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestExecutionProofInterop(t *testing.T) {
	clk := clock.NewFake(t0)
	r := testKernelRing(t, clk, 0)
	const domain = testKernelDomain
	for _, p := range []Purpose{PurposeStepToken, PurposeApprovalProof, PurposeExecutionProof} {
		loadTestKernelKey(t, r, p, domain, string(p))
	}
	b := executionVector(t)
	params := []byte("{}")
	projection := &v2.SafetyProjection{Recipient: b.Recipient, PayloadSha256: b.ParamsSHA256}
	digests, err := adapter.ComputeDigestBinding(adapter.CommandInput{SessionID: b.SessionID, EffectID: b.EffectID, CapabilityID: b.CapabilityID, Recipient: b.Recipient, ParamsJSON: params, Projection: projection})
	if err != nil {
		t.Fatal(err)
	}
	b.ProjectionSHA256 = digests.ProjectionSHA256
	life := KernelTokenLifetime{JTI: "execution-jti", IssuedAt: t0, ExpiresAt: t0.Add(time.Minute)}
	token, err := r.SignExecutionProof(domain, b, life)
	if err != nil {
		t.Fatal(err)
	}
	public, err := NewKernelVerifierFromJWKS(clk, 0, r.JWKS())
	if err != nil {
		t.Fatal(err)
	}
	static, err := adapter.NewVerifierFromJWKS(clk.Now, 0, sdkSet(t, r.JWKS()))
	if err != nil {
		t.Fatal(err)
	}
	remote := adapter.NewJWKSVerifier("https://issuer.test/jwks", &http.Client{Transport: ringTransport{r.JWKSHandler()}}, clk.Now, 0)
	for _, verify := range []func(string, string, ExecutionProofBinding) (KernelTokenLifetime, error){r.VerifyExecutionProof, public.VerifyExecutionProof} {
		if got, err := verify(token, domain, b); err != nil || got.JTI != life.JTI || !got.ExpiresAt.Equal(life.ExpiresAt) {
			t.Fatalf("kernel verification: %v %v", got, err)
		}
	}
	for _, v := range []adapter.ExecutionProofVerifier{static, remote} {
		if got, err := v.VerifyExecutionProof(token, domain, adapter.ExecutionProofBinding(b)); err != nil || got.JTI != life.JTI || !got.ExpiresAt.Equal(life.ExpiresAt) {
			t.Fatalf("SDK verification: %v %v", got, err)
		}
	}
	fp, err := KeysetFingerprint(r.JWKS())
	if err != nil || static.KeysetSHA256() != fp || remote.KeysetSHA256() != fp {
		t.Fatalf("fingerprint mismatch: %s %v", fp, err)
	}
	typ := reflect.TypeOf(b)
	if typ.NumField() != 26 {
		t.Fatal("update execution binding vector")
	}
	for i := range typ.NumField() {
		name := typ.Field(i).Name
		t.Run(name, func(t *testing.T) {
			changed := b
			f := reflect.ValueOf(&changed).Elem().Field(i)
			switch f.Kind() {
			case reflect.String:
				if strings.HasSuffix(name, "SHA256") {
					f.SetString(kernelDigest("changed"))
				} else {
					f.SetString(f.String() + "-other")
				}
			case reflect.Uint32, reflect.Uint64:
				f.SetUint(f.Uint() + 1)
			case reflect.Bool:
				f.SetBool(!f.Bool())
			case reflect.Struct:
				changed.Deadline = changed.Deadline.Add(time.Nanosecond)
			default:
				t.Fatal(name)
			}
			if _, err := public.VerifyExecutionProof(token, domain, changed); !errors.Is(err, ErrInvalidKernelToken) {
				t.Fatalf("kernel accepted %s: %v", name, err)
			}
			if _, err := static.VerifyExecutionProof(token, domain, adapter.ExecutionProofBinding(changed)); !errors.Is(err, adapter.ErrInvalidToken) {
				t.Fatalf("SDK accepted %s: %v", name, err)
			}
		})
	}
	approval := ApprovalProofBinding{Audience: b.Audience, EffectID: b.EffectID, CapabilityVersion: b.CapabilityVersion, Resource: b.Resource,
		ParamsSHA256: b.ParamsSHA256, ProjectionSHA256: b.ProjectionSHA256, Approver: "alice", RevocationEpoch: b.RevocationEpoch}
	approvalLife := life
	approvalLife.JTI = b.ApprovalJTI
	proof, err := r.SignApprovalProof(domain, approval, approvalLife)
	if err != nil {
		t.Fatal(err)
	}
	step := StepTokenBinding{Audience: b.Audience, ExecID: b.ExecID, SessionID: b.SessionID, BusinessLine: b.BusinessLine, EndUser: b.EndUser, ExecEpoch: 1}
	st, err := r.SignStepToken(domain, step, life)
	if err != nil {
		t.Fatal(err)
	}
	for _, other := range []string{proof, st} {
		if _, err := r.VerifyExecutionProof(other, domain, b); err == nil {
			t.Fatal("wrong purpose accepted")
		}
		if _, err := static.VerifyExecutionProof(other, domain, adapter.ExecutionProofBinding(b)); err == nil {
			t.Fatal("SDK accepted wrong purpose")
		}
	}
	if _, err := r.VerifyApprovalProof(token, domain, approval); err == nil {
		t.Fatal("execution proof used as approval")
	}
	if _, err := r.VerifyStepToken(token, domain, step); err == nil {
		t.Fatal("execution proof used as step")
	}
	if _, err := static.VerifyApprovalProof(token, domain, adapter.ApprovalProofBinding(approval)); err == nil {
		t.Fatal("SDK accepted execution proof as approval")
	}
	d := &v2.ControlledDispatch{ProtocolVersion: 1,
		Request: &v2.DispatchRequest{EffectId: b.EffectID, DispatchEpoch: b.DispatchEpoch, DeliveryNo: b.DeliveryNo, CapabilityId: b.CapabilityID,
			CapabilityVersion: b.CapabilityVersion, ParamsSha256: b.ParamsSHA256, Deadline: timestamppb.New(b.Deadline)},
		Command: &v2.BoundCommand{SessionId: b.SessionID, ExecId: b.ExecID, BusinessLine: b.BusinessLine, EndUser: b.EndUser, AdapterId: b.AdapterID,
			ReceiverId: b.ReceiverID, Recipient: b.Recipient, Resource: b.Resource, Operation: b.Operation, CanonicalizerVersion: b.CanonicalizerVersion,
			PolicyVersion: b.PolicyVersion, SessionSeq: b.SessionSeq, ProjectionSha256: b.ProjectionSHA256, DataLabels: []string{"a", "敏感"},
			Payload: &v2.BoundCommand_Json{Json: &v2.JsonCommand{ParamsJson: params, SafetyProjection: projection}}},
		Authorization: &v2.Authorization{ExecutionProof: token, RevocationEpoch: b.RevocationEpoch,
			Approval: &v2.Authorization_Approved{Approved: &v2.ApprovedExecution{Approver: approval.Approver, ApprovalProof: proof}}}}
	guard := adapter.ProofGuard{Now: clk.Now, Verifier: remote, Checker: executionCheck{b.RevocationEpoch}}
	expected := adapter.ControlledExpectation{Domain: domain, Audience: b.Audience, AdapterID: b.AdapterID, ReceiverID: b.ReceiverID,
		Spec: &v2.AdapterCapabilitySpec{CapabilityId: b.CapabilityID, CapabilityVersion: b.CapabilityVersion, CanonicalizerVersion: b.CanonicalizerVersion,
			IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE}}
	got, err := guard.AuthorizeControlled(t.Context(), d, expected)
	if err != nil || got.ExecutionJTI != life.JTI || got.ApprovalJTI != b.ApprovalJTI {
		t.Fatalf("guard: %+v %v", got, err)
	}
	d.Authorization.Approval = &v2.Authorization_Exempt{Exempt: &v2.ExemptExecution{}}
	if _, err := guard.AuthorizeControlled(t.Context(), d, expected); err == nil {
		t.Fatal("forged exemption accepted")
	}
	clk.Advance(time.Minute)
	if _, err := r.VerifyExecutionProof(token, domain, b); !errors.Is(err, ErrExecutionExpired) {
		t.Fatal(err)
	}
	if _, err := remote.VerifyExecutionProof(token, domain, adapter.ExecutionProofBinding(b)); !errors.Is(err, adapter.ErrExecutionExpired) {
		t.Fatal(err)
	}
	if _, err := r.VerifyApprovalProof(proof, domain, approval); !errors.Is(err, ErrApprovalExpired) {
		t.Fatal(err)
	}
	if _, err := remote.VerifyApprovalProof(proof, domain, adapter.ApprovalProofBinding(approval)); !errors.Is(err, adapter.ErrApprovalExpired) {
		t.Fatal(err)
	}
	b.SessionSeq++
	if _, err := r.VerifyExecutionProof(token, domain, b); !errors.Is(err, ErrInvalidKernelToken) {
		t.Fatal("expired mismatch", err)
	}
	if _, err := static.VerifyExecutionProof(token, domain, adapter.ExecutionProofBinding(b)); !errors.Is(err, adapter.ErrInvalidToken) {
		t.Fatal("expired mismatch", err)
	}
}

func TestExecutionProofRotation(t *testing.T) {
	clk := clock.NewFake(t0)
	r := testKernelRing(t, clk, 0)
	const p, d = PurposeExecutionProof, testKernelDomain
	if r.HasExecutionKeys() || r.CanSignExecutionProof(d) {
		t.Fatal("empty keyring")
	}
	loadTestKernelKey(t, r, p, d, "old")
	if !r.HasExecutionKeys() || !r.CanSignExecutionProof(d) || r.CanSignExecutionProof("other") || r.HasStepKeys() {
		t.Fatal("wrong key scope")
	}
	b := executionVector(t)
	life := KernelTokenLifetime{"jti", t0, t0.Add(time.Second)}
	old, err := r.SignExecutionProof(d, b, life)
	if err != nil {
		t.Fatal(err)
	}
	prior, err := adapter.NewVerifierFromJWKS(clk.Now, 0, sdkSet(t, r.JWKS()))
	if err != nil {
		t.Fatal(err)
	}
	loadTestKernelKey(t, r, p, d, "new")
	if current, err := r.SignExecutionProof(d, b, life); err != nil || current != old {
		t.Fatal("premature promotion", err)
	}
	set := r.JWKS()
	slices.Reverse(set.Keys)
	before := slices.Clone(set.Keys)
	sdk := sdkSet(t, set)
	fp, err := KeysetFingerprint(set)
	other, otherErr := adapter.KeysetFingerprint(sdk)
	if err != nil || otherErr != nil || fp != other || len(fp) != 64 || !slices.Equal(before, set.Keys) || sdk.Keys[0].KID != before[0].KID {
		t.Fatal("keyset fingerprint", err, otherErr)
	}
	published, err := adapter.NewVerifierFromJWKS(clk.Now, 0, sdk)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.PromoteKey(p, d, "new"); err != nil {
		t.Fatal(err)
	}
	next, err := r.SignExecutionProof(d, b, life)
	if err != nil || old == next {
		t.Fatal("promotion", err)
	}
	if _, err := prior.VerifyExecutionProof(next, d, adapter.ExecutionProofBinding(b)); !errors.Is(err, adapter.ErrInvalidToken) {
		t.Fatal("unknown kid", err)
	}
	for _, token := range []string{old, next} {
		if _, err := published.VerifyExecutionProof(token, d, adapter.ExecutionProofBinding(b)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.RetireKey(p, d, "old"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.VerifyExecutionProof(old, d, b); err == nil {
		t.Fatal("retired key accepted")
	}
	if _, err := r.VerifyExecutionProof(next, d, b); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []JWK{{}, set.Keys[0]} {
		invalid := JWKS{Keys: []JWK{set.Keys[0], bad}}
		if _, err := KeysetFingerprint(invalid); err == nil {
			t.Fatal("invalid key set")
		}
		if _, err := adapter.KeysetFingerprint(sdkSet(t, invalid)); err == nil {
			t.Fatal("invalid SDK key set")
		}
	}
}

func TestExecutionProofLimits(t *testing.T) {
	clk := clock.NewFake(t0)
	r := testKernelRing(t, clk, 0)
	const d = testKernelDomain
	key := loadTestKernelKey(t, r, PurposeExecutionProof, d, "key")
	b := executionVector(t)
	b.SessionSeq, b.RevocationEpoch, b.DispatchEpoch, b.DeliveryNo = 0, 0, 1, 1
	b.ApprovalRequired, b.ApprovalJTI = false, ""
	life := KernelTokenLifetime{"jti", t0, t0.Add(30 * time.Second)}
	b.Deadline = life.ExpiresAt.Add(time.Nanosecond)
	token, err := r.SignExecutionProof(d, b, life)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.VerifyExecutionProof(token, d, b); err != nil {
		t.Fatal(err)
	}
	if _, err := r.VerifyExecutionProof(token, "other", b); err == nil {
		t.Fatal("wrong domain")
	}
	for _, field := range []string{"session_seq", "revocation_epoch", "approval_required", "approval_jti", "deadline_seconds", "deadline_nanos"} {
		_, m := kernelJWTMap(t, token)
		delete(m, field)
		if _, err := r.VerifyExecutionProof(signKernelTestJWT(t, jwt.SigningMethodEdDSA, key, "key", m), d, b); err == nil {
			t.Fatal("missing", field)
		}
	}
	for _, test := range []struct{ deadline, ttl time.Duration }{{time.Minute * 2, time.Minute + 1}, {30*time.Second + 1, 30*time.Second + 2}} {
		bad := b
		bad.Deadline = t0.Add(test.deadline)
		if _, err := r.SignExecutionProof(d, bad, KernelTokenLifetime{"jti", t0, t0.Add(test.ttl)}); err == nil {
			t.Fatal("excess lifetime")
		}
	}
	clk.Advance(2 * time.Minute)
	for _, field := range []string{"iat", "exp", "deadline_nanos", "purpose", "unknown"} {
		_, m := kernelJWTMap(t, token)
		m[field] = map[string]any{"iat": t0.Add(-time.Minute).Unix(), "exp": life.ExpiresAt.Unix() + 1, "deadline_nanos": 1_000_000_000, "purpose": "approval_proof", "unknown": 1}[field]
		if _, err := r.VerifyExecutionProof(signKernelTestJWT(t, jwt.SigningMethodEdDSA, key, "key", m), d, b); !errors.Is(err, ErrInvalidKernelToken) {
			t.Fatal("invalid expired", field, err)
		}
	}
	for _, labels := range [][]string{nil, {}, {"a", "b"}, {"a", "a"}, {"b", "a"}, {""}, {"\xff"}} {
		x, err := ComputeDataLabelsSHA256(labels)
		y, sdkErr := adapter.ComputeDataLabelsSHA256(labels)
		valid := len(labels) == 0 || slices.Equal(labels, []string{"a", "b"})
		if (err == nil) != valid || (sdkErr == nil) != valid || x != y || (len(labels) == 0 && x != kernelDigest("[]")) {
			t.Fatal(labels, x, y, err, sdkErr)
		}
	}
}
