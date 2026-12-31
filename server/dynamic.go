package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net"
	"slices"
	"sync"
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

// authzBundle 保存某一代业务线热更新的不可变授权快照：
// verifier、nodeAuth、clientAccess、identityDomains 与每条业务线的最小有效版本
// 随单次 atomic.Pointer.Store 同步对外发布，消除跨组件撕裂窗口。
type authzBundle struct {
	version         uint64
	verifier        auth.Verifier
	nodeAuth        node.Authenticator
	clientAccess    auth.ClientAccessPolicy
	identityDomains map[string]string
	allowAllDomains bool
	trackLines      bool
	blFingerprints  map[string]string
	blMinVersion    map[string]uint64
}

func businessLineFingerprint(bl auth.BusinessLine) string {
	type fpPayload struct {
		Name                       string
		Issuer                     string
		IdentityDomain             string
		Keys                       []auth.Key
		JWKSURL                    string
		MaxTTL                     int64
		ManagedCallLimit           *int64
		SessionCreationServiceOnly bool
		ClientRoutes               auth.ClientRouteSettings
	}
	b, _ := json.Marshal(fpPayload{
		Name:                       bl.Name,
		Issuer:                     bl.Issuer,
		IdentityDomain:             bl.IdentityDomain,
		Keys:                       bl.Keys,
		JWKSURL:                    bl.JWKSURL,
		MaxTTL:                     int64(bl.MaxTTL),
		ManagedCallLimit:           bl.ManagedCallLimit,
		SessionCreationServiceOnly: bl.SessionCreationServiceOnly,
		ClientRoutes:               bl.ClientRoutes,
	})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// dynamicAuthz 通过单个原子指针发布完整不可变授权版本，同时实现
// auth.Verifier、auth.VerifierUnwrapper、auth.AuthzVersionChecker、
// auth.ClientAccessPolicy 与 node.Authenticator。
type dynamicAuthz struct {
	bundle atomic.Pointer[authzBundle]

	mu        sync.Mutex
	listeners []func(changed map[string]bool)
}

func newDynamicAuthz(verifier auth.Verifier, nodeAuth node.Authenticator, clientAccess auth.ClientAccessPolicy, allowAllDomains bool, trackLines bool, lines []auth.BusinessLine) *dynamicAuthz {
	d := &dynamicAuthz{}
	d.publish(verifier, nodeAuth, clientAccess, allowAllDomains, trackLines, lines)
	return d
}

// OnReload 注册业务线变更回调（例如断开受影响的 WS/SSE 长连接）。
func (d *dynamicAuthz) OnReload(fn func(changed map[string]bool)) {
	if d == nil || fn == nil {
		return
	}
	d.mu.Lock()
	d.listeners = append(d.listeners, fn)
	d.mu.Unlock()
}

// Publish 原子发布新一代不可变授权快照，并向监听器报告发生变更或被移除的业务线集合。
func (d *dynamicAuthz) Publish(verifier auth.Verifier, nodeAuth node.Authenticator, clientAccess auth.ClientAccessPolicy, lines []auth.BusinessLine) map[string]bool {
	if d == nil {
		return nil
	}
	prev := d.bundle.Load()
	allowAll := false
	trackLines := true
	if prev != nil {
		allowAll = prev.allowAllDomains
		trackLines = prev.trackLines
	}
	return d.publish(verifier, nodeAuth, clientAccess, allowAll, trackLines, lines)
}

// UpdateDomains 仅在非 JWT 模式下原子刷新身份域映射。
func (d *dynamicAuthz) UpdateDomains(lines []auth.BusinessLine) {
	if d == nil {
		return
	}
	prev := d.bundle.Load()
	if prev == nil {
		return
	}
	d.publish(prev.verifier, prev.nodeAuth, prev.clientAccess, prev.allowAllDomains, prev.trackLines, lines)
}

func (d *dynamicAuthz) publish(verifier auth.Verifier, nodeAuth node.Authenticator, clientAccess auth.ClientAccessPolicy, allowAllDomains bool, trackLines bool, lines []auth.BusinessLine) map[string]bool {
	prev := d.bundle.Load()
	var nextVer uint64 = 1
	minVer := make(map[string]uint64, len(lines))
	changed := make(map[string]bool)
	if prev != nil {
		nextVer = prev.version + 1
		maps.Copy(minVer, prev.blMinVersion)
	}

	domains := make(map[string]string, len(lines))
	fps := make(map[string]string, len(lines))
	for _, bl := range lines {
		domains[bl.Name] = bl.IdentityDomain
		fp := businessLineFingerprint(bl)
		fps[bl.Name] = fp
		if prev != nil {
			if oldFP, ok := prev.blFingerprints[bl.Name]; !ok || oldFP != fp {
				minVer[bl.Name] = nextVer
				changed[bl.Name] = true
			}
		} else {
			minVer[bl.Name] = nextVer
		}
	}
	if prev != nil {
		for oldBL := range prev.blFingerprints {
			if _, exists := fps[oldBL]; !exists {
				minVer[oldBL] = nextVer
				changed[oldBL] = true
			}
		}
	}

	next := &authzBundle{
		version:         nextVer,
		verifier:        verifier,
		nodeAuth:        nodeAuth,
		clientAccess:    clientAccess,
		identityDomains: domains,
		allowAllDomains: allowAllDomains,
		trackLines:      trackLines,
		blFingerprints:  fps,
		blMinVersion:    minVer,
	}
	d.bundle.Store(next)

	if len(changed) > 0 {
		d.mu.Lock()
		ls := slices.Clone(d.listeners)
		d.mu.Unlock()
		for _, fn := range ls {
			fn(changed)
		}
	}
	return changed
}

func (d *dynamicAuthz) isCurrent(b *authzBundle, p auth.Principal) bool {
	if b == nil {
		return false
	}
	if p.Unrestricted || !b.trackLines {
		return true
	}
	if p.AuthzVersion() == 0 {
		return true
	}
	if _, exists := b.blFingerprints[p.BusinessLine]; !exists {
		return false
	}
	return p.AuthzVersion() >= b.blMinVersion[p.BusinessLine]
}

// IsAuthzCurrent 报告 p 绑定的授权版本在当前最新快照下是否仍有效。
func (d *dynamicAuthz) IsAuthzCurrent(p auth.Principal) bool {
	if d == nil {
		return false
	}
	return d.isCurrent(d.bundle.Load(), p)
}

func (d *dynamicAuthz) Verify(ctx context.Context, token string) (auth.Principal, error) {
	if d == nil {
		return auth.Principal{}, auth.ErrUnauthenticated
	}
	b := d.bundle.Load()
	if b == nil || b.verifier == nil {
		return auth.Principal{}, auth.ErrUnauthenticated
	}
	p, err := b.verifier.Verify(ctx, token)
	if err != nil {
		return auth.Principal{}, err
	}
	return p.WithAuthzVersion(b.version), nil
}

func (d *dynamicAuthz) UnwrapVerifier() auth.Verifier {
	if d == nil {
		return nil
	}
	b := d.bundle.Load()
	if b == nil {
		return nil
	}
	return b.verifier
}

func (d *dynamicAuthz) Authenticate(ctx context.Context, h *v1.Hello) (node.Identity, error) {
	if d == nil {
		return node.Identity{}, auth.ErrUnauthenticated
	}
	b := d.bundle.Load()
	if b == nil || b.nodeAuth == nil {
		return node.Identity{}, auth.ErrUnauthenticated
	}
	id, err := b.nodeAuth.Authenticate(ctx, h)
	if err != nil {
		return node.Identity{}, err
	}
	id.AuthzVersion = b.version
	return id, nil
}

func (d *dynamicAuthz) AllowsSessionCreation(p auth.Principal) bool {
	if d == nil {
		return false
	}
	b := d.bundle.Load()
	if !d.isCurrent(b, p) {
		return false
	}
	if b.clientAccess == nil {
		return true
	}
	return b.clientAccess.AllowsSessionCreation(p)
}

func (d *dynamicAuthz) AllowsRoute(p auth.Principal, group string) bool {
	if d == nil {
		return false
	}
	b := d.bundle.Load()
	if !d.isCurrent(b, p) {
		return false
	}
	if b.clientAccess == nil {
		return true
	}
	return b.clientAccess.AllowsRoute(p, group)
}

func (d *dynamicAuthz) IdentityDomain(businessLine string) (string, bool) {
	if d == nil {
		return "", false
	}
	b := d.bundle.Load()
	if b == nil || b.allowAllDomains {
		return "", false
	}
	dom, ok := b.identityDomains[businessLine]
	return dom, ok
}

// 保留轻量兼容封装供单测直接构造独立验证器。
type dynamicVerifier struct {
	current atomic.Pointer[auth.Verifier]
}

func newDynamicVerifier(initial auth.Verifier) *dynamicVerifier {
	d := &dynamicVerifier{}
	if initial != nil {
		d.current.Store(&initial)
	}
	return d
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

type dynamicNodeAuth struct {
	current atomic.Pointer[node.Authenticator]
}

func newDynamicNodeAuth(initial node.Authenticator) *dynamicNodeAuth {
	d := &dynamicNodeAuth{}
	if initial != nil {
		d.current.Store(&initial)
	}
	return d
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
