package core

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/ids"
	"yanshi/internal/jcs"
)

func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func approvalFixture(t *testing.T) (ProofGuard, *auth.KernelKeyring, *clock.Fake, *v1.AdapterCapabilitySpec, effect.ApprovalInput) {
	t.Helper()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	keys, err := auth.NewKernelKeyring(clk, 0)
	requireOK(t, err)
	requireOK(t, keys.GenerateKey(auth.PurposeApprovalProof, "billing", "billing-key"))
	verifier, err := auth.NewKernelVerifierFromJWKS(clk, 0, keys.JWKS())
	requireOK(t, err)
	gen := ids.Sequential("test")
	sid, err := gen.Session("user")
	requireOK(t, err)
	key, err := effect.NewKey(gen, sid)
	requireOK(t, err)
	spec := &v1.AdapterCapabilitySpec{CapabilityId: "refund", CapabilityVersion: "v1",
		IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY, IdempotencyWindowSeconds: 120}
	params := []byte(`{"amount":"10","order":"53"}`)
	digest, err := jcs.ParamsSHA256(params)
	requireOK(t, err)
	command := effect.ApprovalInput{
		ApprovalTarget: effect.ApprovalTarget{Key: key, Audience: "refund-adapter", Domain: "billing",
			CapabilityID: spec.CapabilityId, CapabilityVersion: spec.CapabilityVersion,
			Resource: "order/53", Recipient: "billing-system", Approver: "reviewer", RevocationEpoch: 1},
		ParamsJSON: params, RequiredParams: []string{"amount", "order"},
		Projection: &v1.SafetyProjection{PayloadSha256: digest, Recipient: "billing-system", Texts: []string{"退还 10"}},
	}
	return ProofGuard{Approval: effect.Approval{Clock: clk, IDs: gen}, Verifier: verifier, Deduper: &MemDeduper{}}, keys, clk, spec, command
}

func signedRequest(t *testing.T, g ProofGuard, keys *auth.KernelKeyring, command effect.ApprovalInput, jti string) *v1.DispatchRequest {
	t.Helper()
	bind, err := g.Approval.Bind(t.Context(), command)
	requireOK(t, err)
	now := g.Approval.Clock.Now()
	req := &v1.DispatchRequest{EffectId: command.EffectID, CapabilityId: command.CapabilityID, CapabilityVersion: command.CapabilityVersion,
		ParamsSha256: bind.ParamsSHA256, Deadline: timestamppb.New(now.Add(30 * time.Second))}
	if jti == "" {
		proof, err := g.Approval.Sign(t.Context(), keys, command, time.Minute)
		requireOK(t, err)
		req.CapabilityProof = proof.Token
		return req
	}
	// 测试可指定同一个 jti，模拟签发方错误地把它分配给两项效果。
	token, err := keys.SignApprovalProof(command.Domain, auth.ApprovalProofBinding{
		Audience: command.Audience, EffectID: command.EffectID, CapabilityVersion: command.CapabilityVersion,
		Resource: command.Resource, Approver: command.Approver, RevocationEpoch: command.RevocationEpoch,
		ParamsSHA256: bind.ParamsSHA256, ProjectionSHA256: bind.ProjectionSHA256,
	}, auth.KernelTokenLifetime{JTI: jti, IssuedAt: now, ExpiresAt: now.Add(time.Minute)})
	requireOK(t, err)
	req.CapabilityProof = token
	return req
}

func TestProofGuardKeyedRetry(t *testing.T) {
	g, keys, _, spec, command := approvalFixture(t)
	req := signedRequest(t, g, keys, command, "")
	// 字段重排保持 JCS 摘要，重投仍只登记一次。
	command.ParamsJSON = []byte(`{ "order":"53", "amount":"10" }`)
	var first atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			replay, err := g.Authorize(t.Context(), req, spec, command)
			if err != nil {
				t.Error(err)
			} else if !replay {
				first.Add(1)
			}
		})
	}
	wg.Wait()
	if first.Load() != 1 {
		t.Fatalf("first deliveries = %d", first.Load())
	}
}

func TestProofGuardRejectsTamperedBinding(t *testing.T) {
	g, keys, _, spec, command := approvalFixture(t)
	req := signedRequest(t, g, keys, command, "")
	for _, test := range []struct {
		name   string
		change func(*v1.DispatchRequest, *v1.AdapterCapabilitySpec, *effect.ApprovalInput)
	}{
		{"audience", func(_ *v1.DispatchRequest, _ *v1.AdapterCapabilitySpec, in *effect.ApprovalInput) {
			in.Audience = "other"
		}},
		{"domain", func(_ *v1.DispatchRequest, _ *v1.AdapterCapabilitySpec, in *effect.ApprovalInput) {
			in.Domain = "other"
		}},
		{"resource", func(_ *v1.DispatchRequest, _ *v1.AdapterCapabilitySpec, in *effect.ApprovalInput) {
			in.Resource = "order/54"
		}},
		{"approver", func(_ *v1.DispatchRequest, _ *v1.AdapterCapabilitySpec, in *effect.ApprovalInput) {
			in.Approver = "other"
		}},
		{"revocation epoch", func(_ *v1.DispatchRequest, _ *v1.AdapterCapabilitySpec, in *effect.ApprovalInput) {
			in.RevocationEpoch++
		}},
		{"projection", func(_ *v1.DispatchRequest, _ *v1.AdapterCapabilitySpec, in *effect.ApprovalInput) {
			in.Projection = proto.CloneOf(in.Projection)
			in.Projection.Texts = []string{"退还 11"}
		}},
		{"parameters", func(req *v1.DispatchRequest, _ *v1.AdapterCapabilitySpec, in *effect.ApprovalInput) {
			in.ParamsJSON = []byte(`{"amount":"11","order":"53"}`)
			in.Projection = proto.CloneOf(in.Projection)
			req.ParamsSha256 = fmt.Sprintf("%x", sha256.Sum256(in.ParamsJSON))
			in.Projection.PayloadSha256 = req.ParamsSha256
		}},
		{"wire digest", func(req *v1.DispatchRequest, _ *v1.AdapterCapabilitySpec, _ *effect.ApprovalInput) {
			req.ParamsSha256 = "wrong"
		}},
		{"version", func(req *v1.DispatchRequest, spec *v1.AdapterCapabilitySpec, in *effect.ApprovalInput) {
			req.CapabilityVersion, spec.CapabilityVersion, in.CapabilityVersion = "v2", "v2", "v2"
		}},
		{"capability", func(req *v1.DispatchRequest, spec *v1.AdapterCapabilitySpec, in *effect.ApprovalInput) {
			req.CapabilityId, spec.CapabilityId, in.CapabilityID = "other", "other", "other"
		}},
		{"unknown mode", func(_ *v1.DispatchRequest, spec *v1.AdapterCapabilitySpec, _ *effect.ApprovalInput) {
			spec.IdempotencyMode = 42
		}},
		{"missing deadline", func(req *v1.DispatchRequest, _ *v1.AdapterCapabilitySpec, _ *effect.ApprovalInput) {
			req.Deadline = nil
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			r, s, in := proto.CloneOf(req), proto.CloneOf(spec), command
			test.change(r, s, &in)
			if _, err := g.Authorize(t.Context(), r, s, in); !errors.Is(err, auth.ErrInvalidKernelToken) {
				t.Fatalf("tampered dispatch: %v", err)
			}
		})
	}
	if replay, err := g.Authorize(t.Context(), req, spec, command); err != nil || replay {
		t.Fatalf("invalid requests consumed the proof: replay=%v, err=%v", replay, err)
	}
}

func TestProofGuardPreparedCommand(t *testing.T) {
	g, keys, _, spec, command := approvalFixture(t)
	spec.RequiresPrepare, command.RequiresPrepare = true, true
	command.Prepared = &v1.PrepareResponse{
		ImmutableCommand: []byte("prepared refund"), DisplayManifestJcs: []byte(`{"amount":"10"}`),
		ResourceVersion: "revision-1", SafetyProjection: proto.CloneOf(command.Projection),
	}
	command.Prepared.SafetyProjection.PayloadSha256 = fmt.Sprintf("%x", sha256.Sum256(command.Prepared.ImmutableCommand))
	command.ParamsJSON, command.Projection = nil, nil
	req := signedRequest(t, g, keys, command, "")
	modified := command
	modified.Prepared = proto.CloneOf(command.Prepared)
	modified.Prepared.ImmutableCommand = []byte("different refund")
	modified.Prepared.SafetyProjection.PayloadSha256 = fmt.Sprintf("%x", sha256.Sum256(modified.Prepared.ImmutableCommand))
	bind, err := g.Approval.Bind(t.Context(), modified)
	requireOK(t, err)
	changed := proto.CloneOf(req)
	changed.ParamsSha256 = bind.ParamsSHA256
	if _, err := g.Authorize(t.Context(), changed, spec, modified); !errors.Is(err, auth.ErrInvalidKernelToken) {
		t.Fatalf("changed prepared command: %v", err)
	}
	_, err = g.Authorize(t.Context(), req, spec, command)
	requireOK(t, err)
}

func TestProofGuardExpiration(t *testing.T) {
	g, keys, clk, spec, command := approvalFixture(t)
	req := signedRequest(t, g, keys, command, "")
	clk.Advance(30 * time.Second)
	if _, err := g.Authorize(t.Context(), req, spec, command); !errors.Is(err, ErrDispatchDeadline) {
		t.Fatalf("expired dispatch: %v", err)
	}
	req.Deadline = timestamppb.New(clk.Now().Add(time.Minute))
	if replay, err := g.Authorize(t.Context(), req, spec, command); err != nil || replay {
		t.Fatalf("expired delivery consumed the proof: replay=%v, err=%v", replay, err)
	}
	clk.Advance(30 * time.Second)
	if _, err := g.Authorize(t.Context(), req, spec, command); !errors.Is(err, auth.ErrInvalidKernelToken) {
		t.Fatalf("expired proof: %v", err)
	}
}

func TestProofGuardReplayConflict(t *testing.T) {
	for _, mode := range []v1.IdempotencyMode{v1.IdempotencyMode_IDEMPOTENCY_MODE_UNSPECIFIED, v1.IdempotencyMode_IDEMPOTENCY_MODE_NONE, v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY} {
		t.Run(mode.String(), func(t *testing.T) {
			g, keys, _, spec, command := approvalFixture(t)
			spec.IdempotencyMode = mode
			jti, err := g.Approval.IDs.ForSession("proof", command.SessionID)
			requireOK(t, err)
			req := signedRequest(t, g, keys, command, jti)
			_, err = g.Authorize(t.Context(), req, spec, command)
			requireOK(t, err)
			if mode != v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY {
				if _, err := g.Authorize(t.Context(), req, spec, command); !errors.Is(err, ErrReplayConflict) {
					t.Fatalf("replayed proof: %v", err)
				}
			}
			command.Key, err = effect.NewKey(g.Approval.IDs, command.SessionID)
			requireOK(t, err)
			other := signedRequest(t, g, keys, command, jti)
			if _, err := g.Authorize(t.Context(), other, spec, command); !errors.Is(err, ErrReplayConflict) {
				t.Fatalf("reused jti for a different effect: %v", err)
			}
		})
	}
}
