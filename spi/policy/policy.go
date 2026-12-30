// Package policy defines the public runtime governance SPIs for Yanshi:
// content moderation, zero-PII disclosure risk hooks, cross-boundary relay
// authorization, and overload admission control. All requests carry
// spi.TenantContext so a single cloud provider can route rules per business line.
package policy

import (
	"context"
	"log/slog"
	"time"

	"github.com/ruipengliu/yanshi/spi"
)

// Controlled zero-PII policy errors.
var (
	ErrRejected    = spi.NewError("moderation_rejected", "policy: content rejected", nil)
	ErrUnavailable = spi.NewError("policy_unavailable", "policy: governance service unavailable", nil)
	ErrOverloaded  = spi.NewError("admission_overloaded", "policy: admission rejected due to overload", nil)
)

// ModerationStage distinguishes user input vs model output checks.
type ModerationStage string

const (
	StageInput  ModerationStage = "input"
	StageOutput ModerationStage = "output"
)

// MediaRef identifies an image or audio artifact without embedding raw bytes.
type MediaRef struct {
	ArtifactID string
	MimeType   string
	Size       int64
	SHA256     string
}

// ModerationRequest carries content to evaluate under a tenant context.
type ModerationRequest struct {
	Tenant    spi.TenantContext
	Stage     ModerationStage
	SessionID string
	Text      string
	Images    []MediaRef
	Audio     []MediaRef
}

// ModerationVerdict is the fail-closed outcome of moderation.
type ModerationVerdict struct {
	Block  bool
	Labels []string
}

// Moderator checks user inputs and model outputs. Returning a non-nil error
// fails closed (rejects input or retries output).
type Moderator interface {
	Check(ctx context.Context, req ModerationRequest) (ModerationVerdict, error)
}

// DisclosureRequest carries zero-PII metadata about an outbound disclosure exit.
type DisclosureRequest struct {
	Tenant           spi.TenantContext
	SessionID        string
	ExitKind         string
	Recipient        string
	Resource         string
	Labels           []string
	Untrusted        bool
	LocalDestination bool
}

// DisclosureDecision allows a hook to monotonically tighten (never relax) a disclosure decision.
type DisclosureDecision struct {
	Allow           bool
	RequireApproval bool
	Reason          string
}

// DisclosureHook tightens disclosure decisions using external risk/DLP logic.
type DisclosureHook interface {
	TightenDisclosure(ctx context.Context, req DisclosureRequest, base DisclosureDecision) (DisclosureDecision, error)
}

// RelayPolicy decides whether a tenant may relay data to destination.
type RelayPolicy interface {
	AllowRelay(ctx context.Context, tenant spi.TenantContext, destination string) (bool, error)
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

// BuildOptions passes shared runtime context to policy factories.
type BuildOptions struct {
	Production spi.ProductionMode
	Now        func() time.Time
	Logger     *slog.Logger
}

type (
	ModeratorFactory  func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Moderator, error)
	DisclosureFactory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) ([]DisclosureHook, error)
	RelayFactory      func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (RelayPolicy, error)
	AdmissionFactory  func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (AdmissionController, error)
)
