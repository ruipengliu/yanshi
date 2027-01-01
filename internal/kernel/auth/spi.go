package auth

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
)

// PrincipalFromSPI 将公开 spi/auth.Principal 校验并转换为内核 Principal（Fail-Closed）。
func PrincipalFromSPI(p spiauth.Principal, prod spi.ProductionMode) (Principal, error) {
	if p.Unrestricted {
		if bool(prod) {
			return Principal{}, ErrUnauthenticated
		}
		if p.IsService || p.Tenant.BusinessLine != "" || p.Tenant.EndUser != "" {
			return Principal{}, ErrUnauthenticated
		}
		return Principal{Unrestricted: true}.WithExternalClaims(
			p.Subject, p.ClientID, p.Tenant.IdentityDomain, p.Scopes,
		), nil
	}
	if p.Tenant.BusinessLine == "" {
		return Principal{}, ErrUnauthenticated
	}
	if p.IsService {
		if p.Tenant.EndUser != "" {
			return Principal{}, ErrUnauthenticated
		}
		return Principal{
			BusinessLine: p.Tenant.BusinessLine,
		}.WithExternalClaims(p.Subject, p.ClientID, p.Tenant.IdentityDomain, p.Scopes), nil
	}
	if p.Tenant.EndUser == "" {
		return Principal{}, ErrUnauthenticated
	}
	return Principal{
		BusinessLine: p.Tenant.BusinessLine,
		EndUser:      p.Tenant.EndUser,
	}.WithExternalClaims(p.Subject, p.ClientID, p.Tenant.IdentityDomain, p.Scopes), nil
}

// PrincipalToSPI 将内核 Principal 投影为公开 spi/auth.Principal。
func PrincipalToSPI(p Principal) spiauth.Principal {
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

// FromSPI 将 spi/auth.Result 装配为内核 Verifier、可选 ClientAccessPolicy 与身份域查询函数。
func FromSPI(res spiauth.Result, prod spi.ProductionMode) (Verifier, ClientAccessPolicy, func(string) (string, bool), error) {
	if res.Authenticator == nil {
		return nil, nil, nil, errors.New("strategies.auth factory returned nil Authenticator")
	}
	verifier := NewExternalVerifier(func(ctx context.Context, token string) (Principal, error) {
		p, err := res.Authenticator.Verify(ctx, token)
		if err != nil {
			return Principal{}, ErrUnauthenticated
		}
		kp, err := PrincipalFromSPI(p, prod)
		if err != nil {
			return Principal{}, ErrUnauthenticated
		}
		return kp, nil
	})
	var clientAccess ClientAccessPolicy
	var domainFn func(string) (string, bool)
	if res.Directory != nil {
		dir := res.Directory
		clientAccess = spiClientAccess{dir: dir}
		domainFn = func(businessLine string) (string, bool) {
			pol, ok := dir.Lookup(businessLine)
			if !ok || !pol.Known {
				return "", false
			}
			return pol.IdentityDomain, true
		}
	}
	return verifier, clientAccess, domainFn, nil
}

type spiClientAccess struct {
	dir spiauth.TenantDirectory
}

func (a spiClientAccess) AllowsSessionCreation(p Principal) bool {
	if p.Unrestricted || p.Service() {
		return true
	}
	return a.dir.AllowsSessionCreation(PrincipalToSPI(p))
}

func (a spiClientAccess) AllowsRoute(p Principal, group string) bool {
	if p.Unrestricted || p.Service() {
		return true
	}
	return a.dir.AllowsRoute(PrincipalToSPI(p), group)
}
