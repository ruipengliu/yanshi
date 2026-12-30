// Package auth defines the public authentication and dynamic tenant-directory
// SPI for Yanshi. Company SSO / IAM providers implement Authenticator,
// NodeAuthenticator, and TenantDirectory without coupling to local
// businesslines/*.yaml files or concrete *auth.ClientAccess structs.
package auth

import (
	"context"
	"log/slog"
	"time"

	"github.com/ruipengliu/yanshi/spi"
)

// Controlled zero-PII authentication errors.
var (
	ErrUnauthenticated = spi.NewError("unauthenticated", "auth: invalid or missing credentials", nil)
	ErrForbidden       = spi.NewError("forbidden", "auth: access denied", nil)
)

// Principal represents a verified caller identity returned by an Authenticator.
type Principal struct {
	Tenant       spi.TenantContext
	Subject      string
	IsService    bool
	Unrestricted bool
	ClientID     string
	Scopes       []string
}

// Authenticator verifies bearer tokens on incoming HTTP / WebSocket requests.
type Authenticator interface {
	Verify(ctx context.Context, token string) (Principal, error)
}

// NodeAuthenticator verifies node/device connection tokens.
type NodeAuthenticator interface {
	VerifyNode(ctx context.Context, token string) (Principal, error)
}

// TenantPolicy describes per-business-line governance attributes queried dynamically.
type TenantPolicy struct {
	BusinessLine             string
	IdentityDomain           string
	Known                    bool
	ConsentEnabled           map[string]bool
	ManagedCallLimit         int64
	AllowClientSessionCreate bool
	ClientAllowedRoutes      []string
}

// TenantDirectory provides dynamic per-business-line authorization, identity
// domain, consent policy, and managed-call-limit lookups.
type TenantDirectory interface {
	Lookup(businessLine string) (TenantPolicy, bool)
	AllowsSessionCreation(p Principal) bool
	AllowsRoute(p Principal, routeGroup string) bool
}

// BuildOptions supplies runtime context to an Auth Factory.
type BuildOptions struct {
	Production spi.ProductionMode
	Now        func() time.Time
	Logger     *slog.Logger
}

// Result bundles the constructed Authenticator, optional NodeAuthenticator,
// optional TenantDirectory, and optional shutdown hook.
type Result struct {
	Authenticator     Authenticator
	NodeAuthenticator NodeAuthenticator
	Directory         TenantDirectory
	Close             func(context.Context) error
}

// Factory constructs an authentication strategy from YAML v2 strategies.auth configuration.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Result, error)
