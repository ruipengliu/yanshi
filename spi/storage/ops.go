package storage

import (
	"context"

	"github.com/ruipengliu/yanshi/spi"
)

// HealthReport summarizes backend readiness exposed on /readyz.
type HealthReport struct {
	Ready bool  `json:"ready"`
	Err   error `json:"-"`
}

// HealthChecker verifies storage availability for /readyz.
type HealthChecker interface {
	CheckHealth(ctx context.Context, roles map[spi.Role]bool) HealthReport
}

// StaticHealth is a trivial HealthChecker always reporting ready (used by memory backends).
type StaticHealth struct{}

// CheckHealth always returns a healthy report.
func (StaticHealth) CheckHealth(context.Context, map[spi.Role]bool) HealthReport {
	return HealthReport{Ready: true}
}

// Diagnostic status constants emitted by `yanshi doctor` and storage Diagnosers.
const (
	DiagnosticPass = "pass"
	DiagnosticWarn = "warn"
	DiagnosticFail = "fail"
	DiagnosticSkip = "skip"
)

// DiagnosticItem reports one zero-PII operational check result from a provider.
type DiagnosticItem struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Summary string `json:"summary"`
	Hint    string `json:"hint,omitempty"`
}

// Diagnoser is an optional read-only diagnostic hook implemented by storage
// Providers for `yanshi doctor`. Implementations must never mutate data or run
// schema migrations, and must never emit DSNs, credentials, or user data.
type Diagnoser interface {
	Diagnose(ctx context.Context, cfg spi.RawConfig, opts OpenOptions) []DiagnosticItem
}
