// Package spi defines the stable, neutral extension contracts for Yanshi
// infrastructure and runtime strategy providers.
//
// Packages under spi/ depend only on the Go standard library and public api/
// contracts so external deployment repositories can implement cloud-specific
// strategies without importing internal/ packages or heavy runtime drivers.
package spi

import (
	"context"
	"errors"
	"slices"
)

// ProductionMode reports whether the server is running with production
// fail-closed safety gates enabled.
type ProductionMode bool

// Role identifies a deployable Yanshi server role.
type Role string

const (
	RoleGateway Role = "gateway"
	RoleWorker  Role = "worker"
	RoleSandbox Role = "sandbox"
	RoleJanitor Role = "janitor"
	RoleAdapter Role = "adapter"
)

var allRoles = []Role{
	RoleGateway,
	RoleWorker,
	RoleSandbox,
	RoleJanitor,
	RoleAdapter,
}

// AllRoles returns a copy of all supported Yanshi server roles.
func AllRoles() []Role {
	return slices.Clone(allRoles)
}

// Valid reports whether r is a recognized server role.
func (r Role) Valid() bool {
	return slices.Contains(allRoles, r)
}

// TenantContext carries tenant and business-line scope into governance and
// business strategy contracts so a single cloud provider can route per
// business line without coupling the kernel to cloud-specific rules.
type TenantContext struct {
	BusinessLine   string
	EndUser        string
	IdentityDomain string
}

// Lifecycle defines the unified startup, readiness, and graceful-shutdown
// contract for stateful strategy providers.
type Lifecycle interface {
	Start(ctx context.Context) error
	Ready(ctx context.Context) error
	Close(ctx context.Context) error
}

// Starter is implemented by providers that require asynchronous initialization
// or background loops before serving traffic.
type Starter interface {
	Start(ctx context.Context) error
}

// ReadinessChecker is implemented by providers that contribute to /readyz.
type ReadinessChecker interface {
	Ready(ctx context.Context) error
}

// Closer is implemented by providers that hold external connections or
// background resources requiring graceful teardown.
type Closer interface {
	Close(ctx context.Context) error
}

// Validator is implemented by strategy configurations or providers to enforce
// implementation-specific invariants before external connections are opened.
type Validator interface {
	Validate(prod ProductionMode) error
}

// Capabilities declares the semantic security and durability guarantees of a
// strategy implementation for kernel-level fail-closed preflight checks.
type Capabilities struct {
	Durable          bool
	Authenticated    bool
	EncryptedTransit bool
	IsolatedSandbox  bool
	ControlledKeys   bool
	Moderated        bool
	SupportsSharding bool
}

// CapabilityReporter exposes a strategy's semantic capabilities to the kernel
// preflight validator without hardcoding provider names.
type CapabilityReporter interface {
	Capabilities() Capabilities
}

// RawConfig carries a strategy-specific configuration block decoded on demand
// by the target provider factory. Decoders supplied by the server enforce
// strict unknown-field rejection and fail-closed environment expansion.
type RawConfig struct {
	decode func(dst any) error
	empty  bool
}

// ErrNilConfigTarget is returned when RawConfig.Decode receives a nil pointer.
var ErrNilConfigTarget = errors.New("spi: config decode target must be non-nil")

// NewRawConfig wraps a strict decoder function as a RawConfig value.
func NewRawConfig(decode func(dst any) error, empty bool) RawConfig {
	return RawConfig{decode: decode, empty: empty}
}

// EmptyRawConfig returns a RawConfig representing an omitted strategy config block.
func EmptyRawConfig() RawConfig {
	return RawConfig{empty: true}
}

// IsEmpty reports whether no provider-specific configuration block was supplied.
func (r RawConfig) IsEmpty() bool {
	return r.empty || r.decode == nil
}

// Decode decodes the strategy-specific configuration block into dst.
// When the config block is empty, Decode is a no-op and leaves dst untouched.
func (r RawConfig) Decode(dst any) error {
	if dst == nil {
		return ErrNilConfigTarget
	}
	if r.IsEmpty() {
		return nil
	}
	return r.decode(dst)
}
