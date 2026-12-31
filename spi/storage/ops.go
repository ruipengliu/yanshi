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
