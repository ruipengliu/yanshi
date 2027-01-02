package runtime

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func TestSanitizeV2ErrorNeverLeaksShortOrWrappedMarkers(t *testing.T) {
	const secret = "TOK_42"
	cases := []struct {
		name      string
		in        error
		wantCode  string
		wantMatch error
	}{
		{
			name:     "short_arbitrary_error",
			in:       errors.New(secret),
			wantCode: "external_execution_failed",
		},
		{
			name:      "wrapped_sentinel_stripped",
			in:        fmt.Errorf("%w: %s", policy.ErrDenied, secret),
			wantCode:  "policy_denied",
			wantMatch: policy.ErrDenied,
		},
		{
			name:      "wrapped_invalid_proposal_stripped",
			in:        fmt.Errorf("%w: %s", decider.ErrInvalidProposal, secret),
			wantCode:  "decider_invalid_proposal",
			wantMatch: decider.ErrInvalidProposal,
		},
		{
			name:     "wrapped_status_error_preserved_cleanly",
			in:       fmt.Errorf("leak %s: %w", secret, &decider.StatusError{Status: 502}),
			wantCode: "decider_http_5xx",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := sanitizeDeciderError(tc.in)
			if out == nil {
				t.Fatal("got nil error")
			}
			if strings.Contains(out.Error(), secret) {
				t.Fatalf("sanitized error leaked secret: %q", out.Error())
			}
			if gotCode := tracing.ErrorCode(out); gotCode != tc.wantCode {
				t.Fatalf("ErrorCode = %q, want %q", gotCode, tc.wantCode)
			}
			if tc.wantMatch != nil && !errors.Is(out, tc.wantMatch) {
				t.Fatalf("errors.Is(%v, %v) = false", out, tc.wantMatch)
			}
		})
	}
}
