package policy_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestSixDisclosureExits(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kind  policy.ExitKind
		local bool
	}{
		{"reply", policy.ExitReplyArtifact, true},
		{"interaction", policy.ExitInteractionCard, true},
		{"adapter", policy.ExitCapabilityAdapter, false},
		{"memory_schedule", policy.ExitMemoryScheduleWrite, true},
		{"external_loop", policy.ExitExternalLoop, false},
		{"third_party", policy.ExitThirdPartyA2A, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := clock.NewFake(time.Unix(100, 0))
			e := &policy.Evaluator{Clock: clk}
			req := policy.DisclosureRequest{Exit: tc.kind, Local: tc.local, BusinessLine: "own", Destination: "dest"}
			ordinary := policy.Allow
			if tc.kind == policy.ExitThirdPartyA2A {
				ordinary = policy.RequireApproval
			}
			if d, err := e.AuthorizeDisclosure(t.Context(), req); err != nil || d.Decision != ordinary {
				t.Fatalf("ordinary disclosure: %+v, %v", d, err)
			}
			req.Labels = []string{"origin:bl:other"}
			if _, err := e.AuthorizeDisclosure(t.Context(), req); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("cross-line disclosure: %v", err)
			}
			req.Labels = nil
			req.Provenance = v2.Provenance_PROVENANCE_MODEL_RELAY
			req.AllowedLabels = []string{policy.UntrustedExternal}
			want := policy.RequireApproval
			if tc.kind == policy.ExitReplyArtifact {
				want = policy.Allow
			}
			if d, err := e.AuthorizeDisclosure(t.Context(), req); err != nil || d.Decision != want {
				t.Fatalf("relay disclosure: %+v, %v", d, err)
			}
			req.ExplicitApproved, req.ApprovalExpiresAt = true, clk.Now().Add(time.Second)
			if d, err := e.AuthorizeDisclosure(t.Context(), req); err != nil || d.Decision != policy.Allow {
				t.Fatalf("approved disclosure: %+v, %v", d, err)
			}
			clk.Advance(time.Second)
			if _, err := e.AuthorizeDisclosure(t.Context(), req); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("expired approval: %v", err)
			}
		})
	}
}

func TestDisclosureAuthorityBypassesPositiveCache(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	raw := consent.NewMem()
	if err := raw.Put(ctx, "bl", "u", consent.Kind("health"), clk.Now()); err != nil {
		t.Fatal(err)
	}
	cache := consent.NewCache(raw, clk)
	if at, err := cache.Get(ctx, "bl", "u", consent.Kind("health")); err != nil || at.IsZero() {
		t.Fatalf("warm cache: %v, %v", at, err)
	}
	revoked := revocation.NewMem()
	blocked := false
	e := &policy.Evaluator{Clock: clk, Consents: cache, Revocations: revocation.Checker{Store: revoked},
		ArtifactBlocked: func(_ context.Context, sid, id string) (*artifact.Meta, error) {
			m := &artifact.Meta{SessionID: sid, ID: id}
			if blocked {
				m.PurgeState = artifact.PurgeBlocked
			}
			return m, nil
		}}
	req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "bl", EndUser: "u",
		SessionID: "s", ArtifactRefs: []string{"artifact://a"}, TaintContext: policy.TaintContext{Labels: []string{"consent:health"}}}
	if d, err := e.AuthorizeDisclosure(ctx, req); err != nil || d.Decision != policy.Allow {
		t.Fatalf("granted: %+v, %v", d, err)
	}
	blocked = true
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("blocked artifact: %v", err)
	}
	blocked = false
	if err := raw.Delete(ctx, "bl", "u", consent.Kind("health")); err != nil {
		t.Fatal(err)
	}
	if at, _ := cache.Get(ctx, "bl", "u", consent.Kind("health")); at.IsZero() {
		t.Fatal("fixture lost its stale positive entry")
	}
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("withdrawn at the same clock instant: %v", err)
	}
	if err := raw.Put(ctx, "bl", "u", consent.Kind("health"), clk.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := revoked.Revoke(ctx, revocation.Record{
		Key:           revocation.Key{BusinessLine: "bl", EndUser: "u", Kind: "consent", ID: string(consent.Kind("health"))},
		MinValidEpoch: uint64(clk.Now().UnixMicro()) + 1, RevokedAt: clk.Now(), UpdatedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("stale consent behind revocation barrier: %v", err)
	}
	req.Labels, req.ArtifactRefs = nil, nil
	req.Sources = []policy.SourceRef{{Kind: "input", ID: "i", Epoch: 1}}
	if _, err := e.AuthorizeDisclosure(ctx, req); err != nil {
		t.Fatal(err)
	}
	row := revocation.Record{Key: revocation.Key{BusinessLine: "bl", EndUser: "u", Kind: "input", ID: "i"},
		MinValidEpoch: math.MaxInt64, RevokedAt: clk.Now(), UpdatedAt: clk.Now()}
	if _, err := revoked.Revoke(ctx, row); err != nil {
		t.Fatal(err)
	}
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("revoked source: %v", err)
	}
}

type hook func(context.Context, policy.DisclosureRequest, policy.DisclosureDecision) (policy.DisclosureDecision, error)

func (h hook) TightenDisclosure(ctx context.Context, req policy.DisclosureRequest, d policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	return h(ctx, req, d)
}

func TestDisclosureHooksAndUnknownSemantics(t *testing.T) {
	tryAllow := hook(func(_ context.Context, _ policy.DisclosureRequest, _ policy.DisclosureDecision) (policy.DisclosureDecision, error) {
		return policy.DisclosureDecision{Decision: policy.Allow}, nil
	})
	e := &policy.Evaluator{Hooks: []policy.RiskHook{tryAllow}}
	req := policy.DisclosureRequest{Exit: policy.ExitMemoryScheduleWrite, Local: true,
		TaintContext: policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE}}
	if d, err := e.AuthorizeDisclosure(t.Context(), req); err != nil || d.Decision != policy.RequireApproval {
		t.Fatalf("hook weakened approval: %+v, %v", d, err)
	}
	e.Hooks = append([]policy.RiskHook{hook(func(_ context.Context, _ policy.DisclosureRequest, _ policy.DisclosureDecision) (policy.DisclosureDecision, error) {
		return policy.DisclosureDecision{Decision: policy.Deny}, nil
	})}, e.Hooks...)
	if _, err := e.AuthorizeDisclosure(t.Context(), req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("hook weakened denial: %v", err)
	}
	e.Hooks = []policy.RiskHook{tryAllow}
	req.Mandatory = []*v2.MandatoryConstraint{{Kind: "unrecognized", Version: 1}}
	if _, err := e.AuthorizeDisclosure(t.Context(), req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("unknown constraint: %v", err)
	}
	req.Mandatory, req.Exit = nil, 99
	if _, err := e.AuthorizeDisclosure(t.Context(), req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("unknown exit: %v", err)
	}
}

func TestHookCanTightenApprovedDestinationLabels(t *testing.T) {
	req := policy.DisclosureRequest{Exit: policy.ExitCapabilityAdapter, Local: true, AllowUntrusted: true,
		TaintContext: policy.TaintContext{Labels: []string{policy.UntrustedExternal}}}
	for _, outcome := range []policy.DisclosureDecision{
		{Labels: []string{"sensitivity:private"}},
		{RequiredApproval: true},
	} {
		e := &policy.Evaluator{Hooks: []policy.RiskHook{hook(func(context.Context, policy.DisclosureRequest, policy.DisclosureDecision) (policy.DisclosureDecision, error) {
			return outcome, nil
		})}}
		if got, err := e.AuthorizeDisclosure(t.Context(), req); err != nil || got.Decision != policy.RequireApproval {
			t.Fatalf("tightened disclosure: %+v, %v", got, err)
		}
	}
}

func TestTaintLattice(t *testing.T) {
	now := time.Unix(10, 0)
	cv := func(id, version string) *v2.CapabilityVersion {
		return &v2.CapabilityVersion{CapabilityId: id, CapabilityVersion: version}
	}
	a := policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_OTHER_PARTY, Labels: []string{"consent:health"},
		Destinations: []string{"a", "b"}, RestrictDestinations: true, ExpiresAt: now.Add(time.Hour),
		CapabilityScope: []*v2.CapabilityVersion{cv("send", "1"), cv("read", "1")}, RestrictCapabilities: true,
		Sources: []policy.SourceRef{{Kind: "input", ID: "i"}}}
	b := policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_USER_DIRECT, Labels: []string{"consent:health", "origin:bl:another"},
		Destinations: []string{"b", "c"}, RestrictDestinations: true, ExpiresAt: now,
		CapabilityScope: []*v2.CapabilityVersion{cv("send", "2"), cv("read", "1")}, RestrictCapabilities: true,
		Sources: []policy.SourceRef{{Kind: "input", ID: "i"}, {Kind: "input", ID: "j"}}}
	got := policy.Merge(a, b)
	if got.Provenance != a.Provenance || !slices.Equal(got.Labels, []string{"consent:health", policy.NoThirdPartyA2A, "origin:bl:another", policy.UntrustedExternal}) ||
		!slices.Equal(got.Destinations, []string{"b"}) || !got.ExpiresAt.Equal(now) || len(got.Sources) != 2 ||
		len(got.CapabilityScope) != 1 || got.CapabilityScope[0].GetCapabilityId() != "read" {
		t.Fatalf("merge: %+v", got)
	}
	for _, invalid := range []string{"", "origin:bl:", "taint:other", "sensitivity:a\x00", "sensitivity:\xff", "consent:Health"} {
		if _, err := policy.NormalizeLabels([]string{invalid}); !errors.Is(err, policy.ErrDenied) {
			t.Fatalf("invalid label %q accepted: %v", invalid, err)
		}
	}
}

func TestA2AOnlyLabelSurvivesMixedProvenance(t *testing.T) {
	now := time.Unix(10, 0)
	eval := &policy.Evaluator{Clock: clock.NewFake(now)}
	other := policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_OTHER_PARTY}
	web := policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED}
	for _, taint := range []policy.TaintContext{policy.Merge(other, web), policy.Merge(web, other)} {
		if taint.Provenance != web.Provenance || !slices.Contains(taint.Labels, policy.NoThirdPartyA2A) {
			t.Fatalf("lost the source restriction: %+v", taint)
		}
		req := policy.DisclosureRequest{TaintContext: taint, Exit: policy.ExitCapabilityAdapter,
			AllowedLabels: []string{policy.UntrustedExternal}, AllowUntrusted: true}
		for _, exit := range []policy.ExitKind{policy.ExitReplyArtifact, policy.ExitInteractionCard,
			policy.ExitCapabilityAdapter, policy.ExitMemoryScheduleWrite, policy.ExitExternalLoop} {
			req.Exit = exit
			d, err := eval.AuthorizeDisclosure(t.Context(), req)
			if err != nil || d.Decision != policy.Allow || !slices.Contains(d.Labels, policy.NoThirdPartyA2A) {
				t.Fatalf("exit %v: %+v, %v", exit, d, err)
			}
		}
		req.Exit = policy.ExitThirdPartyA2A
		req.ExplicitApproved, req.ApprovalExpiresAt = true, now.Add(time.Minute)
		req.AllowedLabels = append(req.AllowedLabels, policy.NoThirdPartyA2A)
		if d, err := eval.AuthorizeDisclosure(t.Context(), req); !errors.Is(err, policy.ErrDenied) || d.Decision != policy.Deny {
			t.Fatalf("approved A2A received mixed content: %+v, %v", d, err)
		}
	}
}

func TestGrantedMemoryDoesNotAuthorizeUnrelatedOrigins(t *testing.T) {
	ctx := t.Context()
	e := &policy.Evaluator{Revocations: revocation.Checker{Store: revocation.NewMem()}}
	req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "reader", EndUser: "u", Destination: "u",
		TaintContext: policy.TaintContext{Labels: []string{"origin:bl:owner"}, Sources: []policy.SourceRef{
			{BusinessLine: "owner", Kind: "memory", ID: "m", VersionRef: "reader"},
		}}}
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("an unverified grant was sufficient: %v", err)
	}
	e.CheckMemorySource = func(context.Context, string, string, summary.SourceVersion) (bool, string, error) {
		return false, "", nil
	}
	if got, err := e.AuthorizeDisclosure(ctx, req); err != nil || got.Decision != policy.Allow {
		t.Fatalf("verified grant: %+v, %v", got, err)
	}
	original := req
	for _, exit := range []policy.ExitKind{policy.ExitCapabilityAdapter, policy.ExitExternalLoop, policy.ExitThirdPartyA2A} {
		req.Exit = exit
		if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
			t.Fatalf("external exit %v accepted grant: %v", exit, err)
		}
	}
	req = original
	req.Destination = "different-user"
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("wrong recipient accepted grant: %v", err)
	}
	req = original
	req.TaintContext = policy.Merge(req.TaintContext, policy.TaintContext{Labels: []string{"origin:bl:owner"}})
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("grant laundered another fragment with the same origin: %v", err)
	}
}

func TestHealthConsentTracksOwnersBeforeMerge(t *testing.T) {
	ctx := t.Context()
	cs := consent.NewMem()
	if err := cs.Put(ctx, "health-owner", "u", consent.Kind("health"), time.Unix(100, 0)); err != nil {
		t.Fatal(err)
	}
	e := &policy.Evaluator{Consents: cs, Revocations: revocation.Checker{Store: revocation.NewMem()},
		CheckMemorySource: func(context.Context, string, string, summary.SourceVersion) (bool, string, error) {
			return false, "", nil
		}}
	health := policy.DeclareConsentLabels([]string{"origin:bl:health-owner", "consent:health"}, "health-owner")
	health.Sources = []policy.SourceRef{{BusinessLine: "health-owner", Kind: "memory", ID: "health", VersionRef: "reader"}}
	ordinary := policy.TaintContext{Labels: []string{"origin:bl:other"}, Sources: []policy.SourceRef{
		{BusinessLine: "other", Kind: "memory", ID: "ordinary", VersionRef: "reader"},
	}}
	req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "reader", EndUser: "u", Destination: "u",
		TaintContext: policy.Merge(health, ordinary)}
	if got, err := e.AuthorizeDisclosure(ctx, req); err != nil || got.Decision != policy.Allow {
		t.Fatalf("consent from health owner only: %+v, %v", got, err)
	}
	req.TaintContext = policy.Merge(req.TaintContext, policy.TaintContext{Labels: []string{"consent:health"}})
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("foreign consent covered local health data: %v", err)
	}
}

func TestMergeNormalizesOneSidedRestrictions(t *testing.T) {
	for _, right := range []bool{false, true} {
		cvZ := &v2.CapabilityVersion{CapabilityId: "z", CapabilityVersion: "1"}
		cvA := &v2.CapabilityVersion{CapabilityId: "a", CapabilityVersion: "1"}
		input := policy.TaintContext{RestrictDestinations: true, Destinations: []string{"z", "a", "z"},
			RestrictCapabilities: true, CapabilityScope: []*v2.CapabilityVersion{cvZ, cvA, cvZ}}
		a, b := input, policy.TaintContext{}
		if right {
			a, b = b, a
		}
		got := policy.Merge(a, b)
		if !got.RestrictDestinations || !slices.Equal(got.Destinations, []string{"a", "z"}) ||
			!got.RestrictCapabilities || len(got.CapabilityScope) != 2 || got.CapabilityScope[0].GetCapabilityId() != "a" ||
			got.CapabilityScope[1].GetCapabilityId() != "z" {
			t.Fatalf("one-sided merge: %+v", got)
		}
		got.Destinations[0] = "changed"
		got.CapabilityScope[0].CapabilityVersion = "changed"
		if input.Destinations[1] != "a" || cvA.GetCapabilityVersion() != "1" {
			t.Fatal("merge shares one-sided restriction with input")
		}
	}
}

func TestExactSnapshotDisclosureFailsClosed(t *testing.T) {
	allow := func(context.Context, string, string, string, string) error { return nil }
	unavailable := func(context.Context, string, string, string, string) error { return policy.ErrSnapshotUnavailable }
	for _, tc := range []struct {
		name  string
		exit  policy.ExitKind
		check func(context.Context, string, string, string, string) error
	}{
		{"wrong exit", policy.ExitReplyArtifact, allow},
		{"missing checker", policy.ExitExternalLoop, nil},
		{"unavailable", policy.ExitExternalLoop, unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := policy.Evaluator{CheckSnapshotSource: tc.check}
			d, err := e.AuthorizeDisclosure(t.Context(), policy.DisclosureRequest{
				Exit: tc.exit, SessionID: "s", BusinessLine: "biz", EndUser: "user", ExactSnapshotArtifactRef: artifact.URI("snap"),
			})
			if d.Decision != policy.Deny || !errors.Is(err, policy.ErrDenied) || !errors.Is(err, policy.ErrSnapshotUnavailable) {
				t.Fatalf("decision=%v err=%v", d.Decision, err)
			}
		})
	}
}

func TestDisclosureExpiresDuringEvaluation(t *testing.T) {
	for _, change := range []string{"expires", "approval", "authority", "cancel", "expired_at_entry", "cancelled_at_entry"} {
		t.Run(change, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			clk := clock.NewFake(time.Unix(200, 0))
			req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "biz", EndUser: "user", Destination: "user"}
			req.ExpiresAt = clk.Now().Add(time.Second)
			var calls int
			risk := hook(func(_ context.Context, _ policy.DisclosureRequest, d policy.DisclosureDecision) (policy.DisclosureDecision, error) {
				calls++
				switch change {
				case "cancel":
					cancel()
				case "authority": // 下游检查执行时才过期。
				default:
					clk.Advance(time.Second)
				}
				return d, nil
			})
			e := &policy.Evaluator{Clock: clk, Hooks: []policy.RiskHook{risk}}
			switch change {
			case "approval":
				req.Exit = policy.ExitThirdPartyA2A
				req.ExplicitApproved = true
				req.ApprovalExpiresAt = req.ExpiresAt
				req.ExpiresAt = time.Time{}
			case "authority":
				req.Exit = policy.ExitExternalLoop
				req.ExactSnapshotArtifactRef = "artifact://snapshot"
				e.CheckSnapshotSource = func(context.Context, string, string, string, string) error { clk.Advance(time.Second); return nil }
			case "expired_at_entry":
				clk.Advance(time.Second)
			case "cancelled_at_entry":
				cancel()
			}
			d, err := e.AuthorizeDisclosure(ctx, req)
			if !errors.Is(err, policy.ErrDenied) || d.Decision != policy.Deny {
				t.Fatalf("released decision=%v err=%v", d.Decision, err)
			}
			if ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
				t.Fatalf("lost cancellation: %v", err)
			}
			if change == "expired_at_entry" || change == "cancelled_at_entry" {
				if calls != 0 {
					t.Fatal("called hook for invalid request")
				}
			} else if calls != 1 {
				t.Fatal("hook did not run exactly once")
			}
		})
	}
}

func TestMandatoryValidatorsSeeOriginalConstraint(t *testing.T) {
	c := &v2.MandatoryConstraint{Kind: "unsupported", Version: 1, Value: []byte("a")}
	e := &policy.Evaluator{MandatoryValidator: func(copy *v2.MandatoryConstraint) bool {
		copy.Kind = "accepted"
		copy.Value[0] = 'b'
		return false
	}}
	req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true,
		TaintContext:       policy.TaintContext{Mandatory: []*v2.MandatoryConstraint{c}},
		MandatoryValidator: func(copy *v2.MandatoryConstraint) bool { return copy.Kind == "accepted" }}
	if d, err := e.AuthorizeDisclosure(t.Context(), req); !errors.Is(err, policy.ErrDenied) || d.Decision != policy.Deny || c.Kind != "unsupported" || string(c.Value) != "a" {
		t.Fatalf("constraint changed across validators, decision=%v err=%v", d.Decision, err)
	}
}
