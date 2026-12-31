package policy_test

import (
	"context"
	"errors"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

type stubExternalPolicy func(ctx context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error)

func (f stubExternalPolicy) Evaluate(ctx context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	return f(ctx, req, base)
}

func TestCheckInputStagedReturnSemantics(t *testing.T) {
	cases := []struct {
		name    string
		fn      stubExternalPolicy
		wantErr error
	}{
		{
			name: "allow",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{Allow: true}, nil
			},
			wantErr: nil,
		},
		{
			name: "deny_allow_false",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{Allow: false, Reason: "blocked"}, nil
			},
			wantErr: policy.ErrDenied,
		},
		{
			name: "deny_err_rejected",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{}, spipolicy.ErrRejected
			},
			wantErr: policy.ErrDenied,
		},
		{
			name: "fail_closed_require_approval_on_input",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{Allow: true, RequireApproval: true}, nil
			},
			wantErr: policy.ErrDenied,
		},
		{
			name: "fail_closed_labels_on_input",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{Allow: true, Labels: []string{"sensitivity:pii"}}, nil
			},
			wantErr: policy.ErrDenied,
		},
		{
			name: "unavailable_on_transport_error",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{}, spipolicy.ErrUnavailable
			},
			wantErr: policy.ErrCheckUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev := &policy.Evaluator{External: tc.fn}
			err := ev.CheckInput(t.Context(), "bl", "u1", "ses_1")
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("CheckInput = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("CheckInput = %v, want errors.Is(_, %v)", err, tc.wantErr)
			}
		})
	}
}

func TestCheckRelayStagedReturnSemantics(t *testing.T) {
	cases := []struct {
		name      string
		fn        stubExternalPolicy
		wantAllow bool
		wantErr   error
	}{
		{
			name: "allow_plain",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{Allow: true}, nil
			},
			wantAllow: true,
		},
		{
			name: "deny_allow_false",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{Allow: false}, nil
			},
			wantAllow: false,
		},
		{
			name: "deny_err_rejected",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{}, spipolicy.ErrRejected
			},
			wantAllow: false,
		},
		{
			name: "fail_closed_require_approval_on_relay",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{Allow: true, RequireApproval: true}, nil
			},
			wantAllow: false,
			wantErr:   policy.ErrDenied,
		},
		{
			name: "fail_closed_labels_on_relay",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{Allow: true, Labels: []string{"sensitivity:secret"}}, nil
			},
			wantAllow: false,
			wantErr:   policy.ErrDenied,
		},
		{
			name: "unavailable_on_error",
			fn: func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{}, errors.New("boom")
			},
			wantAllow: false,
			wantErr:   policy.ErrCheckUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev := &policy.Evaluator{External: tc.fn}
			allowed, err := ev.CheckRelay(t.Context(), "bl", "u1", "ses_1", "bl/target")
			if allowed != tc.wantAllow {
				t.Fatalf("allowed = %v, want %v (err=%v)", allowed, tc.wantAllow, err)
			}
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want errors.Is(_, %v)", err, tc.wantErr)
			}
		})
	}
}

func TestAuthorizeDisclosureRejectsWeakeningAndClassifiesErrors(t *testing.T) {
	t.Run("cannot_weaken_require_approval", func(t *testing.T) {
		ev := &policy.Evaluator{
			External: stubExternalPolicy(func(_ context.Context, _ spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
				if !base.RequireApproval {
					t.Fatalf("expected base.RequireApproval=true")
				}
				// 即使外部策略返回 Allow=true 且未置 RequireApproval，Tighten 仍必须保持 RequireApproval 不可放宽。
				return spipolicy.Decision{Allow: true, RequireApproval: false}, nil
			}),
		}
		req := policy.DisclosureRequest{
			BusinessLine:   "bl",
			EndUser:        "u1",
			SessionID:      "ses_1",
			Exit:           policy.ExitCapabilityAdapter,
			Destination:    "ext",
			AllowUntrusted: false,
			AllowedLabels:  []string{policy.UntrustedExternal},
			TaintContext:   policy.TaintContext{Provenance: v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED},
		}
		d, err := ev.AuthorizeDisclosure(t.Context(), req)
		if err != nil || d.Decision != policy.RequireApproval || !d.RequiredApproval {
			t.Fatalf("got (%+v, %v), want RequireApproval preserved monotonically", d, err)
		}
	})

	t.Run("err_rejected_maps_to_plain_denied", func(t *testing.T) {
		ev := &policy.Evaluator{
			External: stubExternalPolicy(func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{}, spipolicy.ErrRejected
			}),
		}
		req := policy.DisclosureRequest{
			BusinessLine: "bl",
			EndUser:      "u1",
			SessionID:    "ses_1",
			Exit:         policy.ExitReplyArtifact,
			Destination:  "end_user",
		}
		d, err := ev.AuthorizeDisclosure(t.Context(), req)
		if !errors.Is(err, policy.ErrDenied) || errors.Is(err, policy.ErrCheckUnavailable) || d.Decision != policy.Deny {
			t.Fatalf("got (%+v, %v), want plain Deny/ErrDenied", d, err)
		}
		var df *policy.DisclosureFailure
		if errors.As(err, &df) {
			t.Fatalf("ErrRejected should return deterministic ErrDenied, not *DisclosureFailure: %v", err)
		}
	})

	t.Run("context_deadline_maps_to_unavailable", func(t *testing.T) {
		ev := &policy.Evaluator{
			External: stubExternalPolicy(func(_ context.Context, _ spipolicy.Request, _ spipolicy.Decision) (spipolicy.Decision, error) {
				return spipolicy.Decision{}, context.DeadlineExceeded
			}),
		}
		req := policy.DisclosureRequest{
			BusinessLine: "bl",
			EndUser:      "u1",
			SessionID:    "ses_1",
			Exit:         policy.ExitReplyArtifact,
			Destination:  "end_user",
		}
		_, err := ev.AuthorizeDisclosure(t.Context(), req)
		if !errors.Is(err, policy.ErrCheckUnavailable) {
			t.Fatalf("got %v, want ErrCheckUnavailable", err)
		}
	})
}
