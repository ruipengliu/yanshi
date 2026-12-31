package server

import (
	"context"
	"net"
	"sync/atomic"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
)

func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// dynamicVerifier wraps auth.Verifier in an atomic pointer so businessline
// snapshots (including static keys and JWKS endpoints) can be hot-reloaded
// atomically without restarting the process.
type dynamicVerifier struct {
	current atomic.Pointer[auth.Verifier]
}

func newDynamicVerifier(initial auth.Verifier) *dynamicVerifier {
	d := &dynamicVerifier{}
	d.Swap(initial)
	return d
}

func (d *dynamicVerifier) Swap(v auth.Verifier) {
	if d == nil || v == nil {
		return
	}
	d.current.Store(&v)
}

func (d *dynamicVerifier) Verify(ctx context.Context, token string) (auth.Principal, error) {
	if d == nil {
		return auth.Principal{}, auth.ErrUnauthenticated
	}
	vp := d.current.Load()
	if vp == nil || *vp == nil {
		return auth.Principal{}, auth.ErrUnauthenticated
	}
	return (*vp).Verify(ctx, token)
}

func (d *dynamicVerifier) UnwrapVerifier() auth.Verifier {
	if d == nil {
		return nil
	}
	vp := d.current.Load()
	if vp == nil {
		return nil
	}
	return *vp
}

// dynamicNodeAuth wraps node.Authenticator for atomic businessline reloads.
type dynamicNodeAuth struct {
	current atomic.Pointer[node.Authenticator]
}

func newDynamicNodeAuth(initial node.Authenticator) *dynamicNodeAuth {
	d := &dynamicNodeAuth{}
	d.Swap(initial)
	return d
}

func (d *dynamicNodeAuth) Swap(a node.Authenticator) {
	if d == nil || a == nil {
		return
	}
	d.current.Store(&a)
}

func (d *dynamicNodeAuth) Authenticate(ctx context.Context, h *v1.Hello) (node.Identity, error) {
	if d == nil {
		return node.Identity{}, auth.ErrUnauthenticated
	}
	ap := d.current.Load()
	if ap == nil || *ap == nil {
		return node.Identity{}, auth.ErrUnauthenticated
	}
	return (*ap).Authenticate(ctx, h)
}

// dynamicIdentityDomains holds atomically swappable per-business-line identity
// domain mappings updated whenever businesslines reload.
type dynamicIdentityDomains struct {
	allowAll bool
	domains  atomic.Pointer[map[string]string]
}

func newDynamicIdentityDomains(allowAll bool, lines []auth.BusinessLine) *dynamicIdentityDomains {
	p := &dynamicIdentityDomains{allowAll: allowAll}
	p.Update(lines)
	return p
}

func (p *dynamicIdentityDomains) Update(lines []auth.BusinessLine) {
	if p == nil {
		return
	}
	dMap := make(map[string]string, len(lines))
	for _, bl := range lines {
		dMap[bl.Name] = bl.IdentityDomain
	}
	p.domains.Store(&dMap)
}

func (p *dynamicIdentityDomains) IdentityDomain(businessLine string) (string, bool) {
	if p == nil || p.allowAll {
		return "", false
	}
	m := p.domains.Load()
	if m == nil {
		return "", false
	}
	d, ok := (*m)[businessLine]
	return d, ok
}
