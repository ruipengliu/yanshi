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
	"github.com/ruipengliu/yanshi/spi/config"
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
	AllowClientSessionCreate bool
	ClientAllowedRoutes      []string
}

// TenantDirectory provides dynamic per-business-line authorization and identity
// domain lookups.
type TenantDirectory interface {
	Lookup(businessLine string) (TenantPolicy, bool)
	AllowsSessionCreation(p Principal) bool
	AllowsRoute(p Principal, routeGroup string) bool
}

// BusinessLineReloader is optionally implemented by an Authenticator that
// atomically refreshes tenant verification rules when sources.businesslines changes.
type BusinessLineReloader interface {
	ReloadBusinessLines(ctx context.Context, doc config.DocumentSnapshot) (changed map[string]bool, err error)
}

// BuildOptions supplies runtime context to an Auth Factory.
type BuildOptions struct {
	Production     spi.ProductionMode
	Now            func() time.Time
	Logger         *slog.Logger
	RuntimeAddr    string
	InsecureRemote bool
	Offline        bool
	BusinessLines  config.ByteSource
}

// Result bundles the constructed Authenticator, optional NodeAuthenticator,
// and optional TenantDirectory. An Authenticator holding external resources
// requiring graceful teardown should also implement spi.Closer.
type Result struct {
	Authenticator     Authenticator
	NodeAuthenticator NodeAuthenticator
	Directory         TenantDirectory
}

// Factory constructs an authentication strategy from YAML strategies.auth configuration.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Result, error)
