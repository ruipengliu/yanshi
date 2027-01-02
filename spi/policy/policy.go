// Package policy defines the public runtime governance SPIs for Yanshi:
// a unified fail-closed policy evaluation hook (input admission, outbound
// disclosure/effect risk tightening, cross-boundary authorization) and overload
// admission control. All requests carry spi.TenantContext so an enterprise
// provider can route rules per business line.
package policy

import (
	"context"
	"log/slog"
	"time"

	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/secrets"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// Controlled zero-PII policy errors.
var (
	ErrRejected    = spi.NewError("policy_rejected", "policy: action rejected", nil)
	ErrUnavailable = spi.NewError("policy_unavailable", "policy: governance service unavailable", nil)
	ErrOverloaded  = spi.NewError("admission_overloaded", "policy: admission rejected due to overload", nil)
)

// Stage identifies which kernel boundary is being evaluated.
//
// Per-stage return semantics:
//   - StageInput: consumes Allow and Reason. Returning RequireApproval=true or
//     non-empty Labels cannot be honored at input admission and fails closed.
//   - StageRelay: evaluates explicit consent to relay untrusted external data
//     (base.Allow is false). Consumes Allow and Reason; returning Allow=true
//     with RequireApproval=true or non-empty Labels fails closed.
//   - StageOutput / StageDisclosure: consumes Allow, RequireApproval, Labels,
//     and Reason, and may only monotonically tighten the kernel's baseline.
type Stage string

const (
	StageInput      Stage = "input"
	StageOutput     Stage = "output"
	StageDisclosure Stage = "disclosure"
	StageRelay      Stage = "relay"
)

// Request carries zero-PII metadata and optional boundary context for a policy decision.
type Request struct {
	Tenant           spi.TenantContext
	Stage            Stage
	SessionID        string
	ExitKind         string
	Destination      string
	Resource         string
	Labels           []string
	Untrusted        bool
	LocalDestination bool
}

// Decision is the fail-closed outcome returned by an external policy evaluator.
// Policy hooks may only monotonically tighten (never relax) the kernel's baseline decision.
type Decision struct {
	Allow           bool
	RequireApproval bool
	Reason          string
	Labels          []string
}

// Evaluator evaluates fail-closed runtime policy boundaries.
// Returning a non-nil error fails closed.
type Evaluator interface {
	Evaluate(ctx context.Context, req Request, base Decision) (Decision, error)
}

// AdmissionRequest carries overload-admission metadata for a new execution.
type AdmissionRequest struct {
	Tenant    spi.TenantContext
	SessionID string
	Resume    bool
}

// AdmissionController rejects new work when the cluster or tenant is overloaded.
type AdmissionController interface {
	Admit(ctx context.Context, req AdmissionRequest) error
}

// QueueLimiter is optionally implemented by an AdmissionController that
// also enforces atomic workqueue ready/per-user caps on session wakeups.
type QueueLimiter interface {
	QueueLimits() (maxReady, maxActivePerUser int)
}

// BuildOptions passes shared runtime context to policy factories.
type BuildOptions struct {
	Production  spi.ProductionMode
	Roles       map[spi.Role]bool
	Now         func() time.Time
	Logger      *slog.Logger
	Secrets     secrets.SecretStore
	QueueDepths func(ctx context.Context) ([]storage.WorkDepth, error)
}

type (
	EvaluatorFactory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Evaluator, error)
	AdmissionFactory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (AdmissionController, error)
)
