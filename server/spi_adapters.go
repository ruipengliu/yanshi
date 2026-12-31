package server

import (
	"context"
	"errors"
	"io"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
)

// --- Auth & TenantDirectory adapters ---

func toKernelPrincipal(p spiauth.Principal, prod spi.ProductionMode) (auth.Principal, error) {
	if p.Unrestricted {
		if bool(prod) {
			return auth.Principal{}, auth.ErrUnauthenticated
		}
		if p.IsService || p.Tenant.BusinessLine != "" || p.Tenant.EndUser != "" {
			return auth.Principal{}, auth.ErrUnauthenticated
		}
		return auth.Principal{Unrestricted: true}.WithExternalClaims(
			p.Subject, p.ClientID, p.Tenant.IdentityDomain, p.Scopes,
		), nil
	}
	if p.Tenant.BusinessLine == "" {
		return auth.Principal{}, auth.ErrUnauthenticated
	}
	if p.IsService {
		if p.Tenant.EndUser != "" {
			return auth.Principal{}, auth.ErrUnauthenticated
		}
		return auth.Principal{
			BusinessLine: p.Tenant.BusinessLine,
		}.WithExternalClaims(p.Subject, p.ClientID, p.Tenant.IdentityDomain, p.Scopes), nil
	}
	if p.Tenant.EndUser == "" {
		return auth.Principal{}, auth.ErrUnauthenticated
	}
	return auth.Principal{
		BusinessLine: p.Tenant.BusinessLine,
		EndUser:      p.Tenant.EndUser,
	}.WithExternalClaims(p.Subject, p.ClientID, p.Tenant.IdentityDomain, p.Scopes), nil
}

func toSPIPrincipal(p auth.Principal) spiauth.Principal {
	return spiauth.Principal{
		Tenant: spi.TenantContext{
			BusinessLine:   p.BusinessLine,
			EndUser:        p.EndUser,
			IdentityDomain: p.IdentityDomain(),
		},
		Subject:      p.Subject(),
		IsService:    p.Service(),
		Unrestricted: p.Unrestricted,
		ClientID:     p.ClientID(),
		Scopes:       p.Scopes(),
	}
}

func adaptSPIAuth(res spiauth.Result, prod spi.ProductionMode) (auth.Verifier, node.Authenticator, auth.ClientAccessPolicy, func(string) (string, bool), error) {
	if res.Authenticator == nil {
		return nil, nil, nil, nil, errors.New("strategies.auth factory returned nil Authenticator")
	}
	verifier := auth.NewExternalVerifier(func(ctx context.Context, token string) (auth.Principal, error) {
		p, err := res.Authenticator.Verify(ctx, token)
		if err != nil {
			return auth.Principal{}, auth.ErrUnauthenticated
		}
		kp, err := toKernelPrincipal(p, prod)
		if err != nil {
			return auth.Principal{}, auth.ErrUnauthenticated
		}
		return kp, nil
	})
	var nodeAuth node.Authenticator
	if res.NodeAuthenticator != nil {
		nodeAuth = spiNodeAuthAdapter{na: res.NodeAuthenticator}
	} else {
		nodeAuth = node.TokenAuth{Verifier: verifier}
	}
	var clientAccess auth.ClientAccessPolicy
	var domainFn func(string) (string, bool)
	if res.Directory != nil {
		dir := res.Directory
		clientAccess = spiClientAccessAdapter{dir: dir}
		domainFn = func(businessLine string) (string, bool) {
			pol, ok := dir.Lookup(businessLine)
			if !ok || !pol.Known {
				return "", false
			}
			return pol.IdentityDomain, true
		}
	}
	return verifier, nodeAuth, clientAccess, domainFn, nil
}

type spiNodeAuthAdapter struct {
	na spiauth.NodeAuthenticator
}

func (a spiNodeAuthAdapter) Authenticate(ctx context.Context, h *v1.Hello) (node.Identity, error) {
	p, err := a.na.VerifyNode(ctx, h.GetToken())
	if err != nil || p.Unrestricted || p.IsService || p.Tenant.BusinessLine == "" || p.Tenant.EndUser == "" {
		return node.Identity{}, auth.ErrUnauthenticated
	}
	if h.GetBusinessLine() != "" && h.GetBusinessLine() != p.Tenant.BusinessLine {
		return node.Identity{}, auth.ErrUnauthenticated
	}
	if h.GetEndUser() != "" && h.GetEndUser() != p.Tenant.EndUser {
		return node.Identity{}, auth.ErrUnauthenticated
	}
	return node.Identity{
		BusinessLine: p.Tenant.BusinessLine,
		EndUser:      p.Tenant.EndUser,
		Claims:       auth.NewExternalClaims(p.Subject, p.ClientID, p.Tenant.IdentityDomain, p.Scopes),
	}, nil
}

type spiClientAccessAdapter struct {
	dir spiauth.TenantDirectory
}

func (a spiClientAccessAdapter) AllowsSessionCreation(p auth.Principal) bool {
	if p.Unrestricted || p.Service() {
		return true
	}
	return a.dir.AllowsSessionCreation(toSPIPrincipal(p))
}

func (a spiClientAccessAdapter) AllowsRoute(p auth.Principal, group string) bool {
	if p.Unrestricted || p.Service() {
		return true
	}
	return a.dir.AllowsRoute(toSPIPrincipal(p), group)
}

// --- Secrets -> Outbox TokenCodec adapter ---

func outboxCodecFromSecrets(ring spisecrets.OutboxKeyRing) (*outbox.TokenCodec, error) {
	if ring.ActiveKID == "" && len(ring.Keys) == 0 && len(ring.PartitionKey) == 0 {
		return nil, nil
	}
	return outbox.NewTokenCodec(outbox.TokenConfig{
		ActiveKID:    ring.ActiveKID,
		Keys:         ring.Keys,
		PartitionKey: ring.PartitionKey,
	})
}

// --- RateLimit adapter ---

type spiRateLimiterAdapter struct {
	l spiratelimit.Limiter
}

func adaptSPIRateLimiter(l spiratelimit.Limiter) httpapi.ContextLimiter {
	if l == nil {
		return nil
	}
	return spiRateLimiterAdapter{l: l}
}

func (a spiRateLimiterAdapter) Acquire(businessLine, endUser string, isStream bool) (func(), bool) {
	return a.AcquireContext(context.Background(), businessLine, endUser, isStream)
}

func (a spiRateLimiterAdapter) AcquireStream(businessLine, endUser string) (func(), bool) {
	return a.AcquireStreamContext(context.Background(), businessLine, endUser)
}

func (a spiRateLimiterAdapter) AcquireContext(ctx context.Context, businessLine, endUser string, isStream bool) (func(), bool) {
	tenant := spi.TenantContext{BusinessLine: businessLine, EndUser: endUser}
	if isStream {
		return a.AcquireStreamContext(ctx, businessLine, endUser)
	}
	ok, err := a.l.AllowRequest(ctx, tenant)
	if err != nil || !ok {
		return nil, false
	}
	return func() {}, true
}

func (a spiRateLimiterAdapter) AcquireStreamContext(ctx context.Context, businessLine, endUser string) (func(), bool) {
	tenant := spi.TenantContext{BusinessLine: businessLine, EndUser: endUser}
	rel, ok, err := a.l.AcquireStream(ctx, tenant)
	if err != nil || !ok {
		return nil, false
	}
	if rel == nil {
		rel = func() {}
	}
	return rel, true
}

// --- Admission adapter ---

type spiAdmissionAdapter struct {
	c spipolicy.AdmissionController
}

func adaptSPIAdmission(c spipolicy.AdmissionController) service.Admission {
	if c == nil {
		return nil
	}
	return spiAdmissionAdapter{c: c}
}

func (a spiAdmissionAdapter) Admit(ctx context.Context, businessLine string) error {
	err := a.c.Admit(ctx, spipolicy.AdmissionRequest{
		Tenant: spi.TenantContext{BusinessLine: businessLine},
	})
	if err != nil {
		return service.ErrOverloaded
	}
	return nil
}

// --- Blob adapter ---

type spiBlobStoreAdapter struct {
	s spiblob.Store
}

func adaptSPIBlobStore(s spiblob.Store) artifact.BlobStore {
	if s == nil {
		return nil
	}
	return spiBlobStoreAdapter{s: s}
}

func (a spiBlobStoreAdapter) Put(ctx context.Context, key string, r io.Reader) error {
	return a.s.Put(ctx, key, r)
}

func (a spiBlobStoreAdapter) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := a.s.Get(ctx, key)
	if errors.Is(err, spiblob.ErrNotFound) {
		return nil, errors.Join(artifact.ErrNotFound, spiblob.ErrNotFound)
	}
	return rc, err
}

func (a spiBlobStoreAdapter) Copy(ctx context.Context, src, dst string) error {
	err := a.s.Copy(ctx, src, dst)
	if errors.Is(err, spiblob.ErrNotFound) {
		return errors.Join(artifact.ErrNotFound, spiblob.ErrNotFound)
	}
	return err
}

func (a spiBlobStoreAdapter) Delete(ctx context.Context, key string) error {
	err := a.s.Delete(ctx, key)
	if errors.Is(err, spiblob.ErrNotFound) {
		return errors.Join(artifact.ErrNotFound, spiblob.ErrNotFound)
	}
	return err
}
