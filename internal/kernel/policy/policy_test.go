package policy_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

type funcPolicy func(context.Context, spipolicy.Request, spipolicy.Decision) (spipolicy.Decision, error)

func (f funcPolicy) Evaluate(ctx context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	return f(ctx, req, base)
}

func TestFiveDisclosureExits(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kind  policy.ExitKind
		local bool
	}{
		{"reply", policy.ExitReplyArtifact, true},
		{"interaction", policy.ExitInteractionCard, true},
		{"adapter", policy.ExitCapabilityAdapter, false},
		{"schedule", policy.ExitScheduleWrite, true},
		{"external_loop", policy.ExitExternalLoop, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := clock.NewFake(time.Unix(100, 0))
			e := &policy.Evaluator{Clock: clk}
			req := policy.DisclosureRequest{Exit: tc.kind, Local: tc.local, BusinessLine: "own", Destination: "dest"}
			if d, err := e.AuthorizeDisclosure(t.Context(), req); err != nil || d.Decision != policy.Allow {
				t.Fatalf("ordinary disclosure: %+v, %v", d, err)
			}
			req.Labels = []string{"origin:bl:other"}
			if _, err := e.AuthorizeDisclosure(t.Context(), req); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("cross-line disclosure: %v", err)
			}
			req.Labels = nil
			req.Provenance = v1.Provenance_PROVENANCE_MODEL_RELAY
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

func TestArtifactBlockAndExternalPolicyFailClosed(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	blocked := false
	e := &policy.Evaluator{
		Clock: clk,
		ArtifactBlocked: func(_ context.Context, sid, id string) (*artifact.Meta, error) {
			m := &artifact.Meta{SessionID: sid, ID: id}
			if blocked {
				m.PurgeState = artifact.PurgeBlocked
			}
			return m, nil
		},
	}
	req := policy.DisclosureRequest{
		Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "bl", EndUser: "u",
		SessionID: "s", ArtifactRefs: []string{"artifact://a"},
	}
	if d, err := e.AuthorizeDisclosure(ctx, req); err != nil || d.Decision != policy.Allow {
		t.Fatalf("allowed artifact: %+v, %v", d, err)
	}
	blocked = true
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("blocked artifact: %v", err)
	}
	blocked = false

	// 外部策略 SPI 只能单调收紧，不可放宽；异常必须安全失败。
	e.External = funcPolicy(func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
		return spipolicy.Decision{}, errors.New("upstream down")
	})
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("external policy error must fail closed: %v", err)
	}
	if err := e.CheckInput(ctx, "bl", "u", "s"); !errors.Is(err, policy.ErrCheckUnavailable) {
		t.Fatalf("CheckInput error = %v, want ErrCheckUnavailable", err)
	}

	e.External = funcPolicy(func(_ context.Context, r spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
		if r.Stage == spipolicy.StageOutput {
			return spipolicy.Decision{Allow: false, Reason: "blocked_output"}, nil
		}
		if r.Stage == spipolicy.StageInput {
			return spipolicy.Decision{Allow: false, Reason: "blocked_input"}, nil
		}
		return base, nil
	})
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("external policy deny output: %v", err)
	}
	if err := e.CheckInput(ctx, "bl", "u", "s"); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("external policy deny input: %v", err)
	}
}
