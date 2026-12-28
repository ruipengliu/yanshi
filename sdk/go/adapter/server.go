package adapter

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"net/http"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// AdapterTokenHeader carries the shared caller authentication token for /v2/adapter/* requests.
const AdapterTokenHeader = "X-Yanshi-Adapter-Token" //nolint:gosec // G101: HTTP header name, not a credential

// ServerConfig configures NewProtectedHandler.
type ServerConfig struct {
	// Token, when non-empty, requires callers on /v2/adapter/* to supply a matching X-Yanshi-Adapter-Token header.
	Token string
	// AllowLegacyDispatch enables the uncontrolled POST /v2/adapter/dispatch route when true.
	// By default it is rejected with HTTP 403 Forbidden.
	AllowLegacyDispatch bool
	// Adapters registers the capability adapters exposed by the server.
	Adapters []Adapter
}

// NewProtectedHandler serves GET /readyz and /v2/adapter/* with Cache-Control: no-store,
// constant-time X-Yanshi-Adapter-Token verification (when Token is set), and default rejection
// of uncontrolled POST /v2/adapter/dispatch requests.
func NewProtectedHandler(cfg ServerConfig) http.Handler {
	inner := NewHTTPHandler(cfg.Adapters...)
	expectedToken := []byte(cfg.Token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method == http.MethodGet && r.URL.Path == "/readyz" {
			w.Header().Set("Content-Type", ContentTypeJSON)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
			return
		}
		if len(expectedToken) > 0 {
			got := []byte(r.Header.Get(AdapterTokenHeader))
			if subtle.ConstantTimeCompare(got, expectedToken) != 1 {
				w.Header().Set("Content-Type", ContentTypeJSON)
				w.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "unauthorized"})
				return
			}
		}
		if !cfg.AllowLegacyDispatch && r.URL.Path == "/v2/adapter/dispatch" {
			http.Error(w, ErrExecutionDenied.Error(), http.StatusForbidden)
			return
		}
		inner.ServeHTTP(w, r)
	})
}

// GuardedControlledAdapter wraps a capability adapter so DispatchControlled always enforces
// ProofGuard.AuthorizeControlled before invoking OnDispatch.
type GuardedControlledAdapter struct {
	Adapter
	Desc        Descriptor
	Guard       ProofGuard
	Expectation func(*v2.ControlledDispatch) ControlledExpectation
	OnDispatch  func(ctx context.Context, req *v2.ControlledDispatch, decision ControlledDecision) (*v2.DispatchResponse, error)
}

// Descriptor returns the published capability descriptor, filling Spec from the embedded Adapter when omitted.
func (g *GuardedControlledAdapter) Descriptor() Descriptor {
	desc := g.Desc
	if desc.Spec == nil && g.Adapter != nil {
		desc.Spec = g.Adapter.Spec()
	}
	return desc
}

// Dispatch fails closed with ErrExecutionDenied when no inner Adapter is configured.
func (g *GuardedControlledAdapter) Dispatch(ctx context.Context, req *v2.DispatchRequest) (*v2.DispatchResponse, error) {
	if g.Adapter == nil {
		return nil, ErrExecutionDenied
	}
	return g.Adapter.Dispatch(ctx, req)
}

// DispatchControlled verifies the ControlledDispatch envelope via ProofGuard before calling OnDispatch.
func (g *GuardedControlledAdapter) DispatchControlled(ctx context.Context, req *v2.ControlledDispatch) (*v2.DispatchResponse, error) {
	if g.Expectation == nil || g.OnDispatch == nil {
		return nil, ErrExecutionDenied
	}
	decision, err := g.Guard.AuthorizeControlled(ctx, req, g.Expectation(req))
	if err != nil {
		return nil, err
	}
	return g.OnDispatch(ctx, req, decision)
}
