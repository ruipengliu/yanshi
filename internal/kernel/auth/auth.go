// Package auth 验证业务线签发的身份令牌，并管理内核的步令牌与审批凭证。
//
// 身份令牌由业务线用自己的私钥签发，yanshi 持业务线的公钥：用户令牌代表一个 EndUser，
// 服务令牌代表业务线服务端。内核凭据使用独立的 Ed25519 密钥环。
package auth

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/golang-jwt/jwt/v5"
	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ExternalClaims 保存由外部认证器（spi/auth）核验并透传的不可变身份声明。
// 通过不可变指针挂载在 Principal / node.Identity / channel.Identity 上，保持结构体可比较性。
type ExternalClaims struct {
	subject        string
	clientID       string
	identityDomain string
	scopes         []string
}

// NewExternalClaims 构造不可变外部身份声明；全部字段为空时返回 nil。
func NewExternalClaims(subject, clientID, identityDomain string, scopes []string) *ExternalClaims {
	if subject == "" && clientID == "" && identityDomain == "" && len(scopes) == 0 {
		return nil
	}
	return &ExternalClaims{
		subject:        subject,
		clientID:       clientID,
		identityDomain: identityDomain,
		scopes:         slices.Clone(scopes),
	}
}

func (c *ExternalClaims) Subject() string {
	if c == nil {
		return ""
	}
	return c.subject
}

func (c *ExternalClaims) ClientID() string {
	if c == nil {
		return ""
	}
	return c.clientID
}

func (c *ExternalClaims) IdentityDomain() string {
	if c == nil {
		return ""
	}
	return c.identityDomain
}

func (c *ExternalClaims) Scopes() []string {
	if c == nil || len(c.scopes) == 0 {
		return nil
	}
	return slices.Clone(c.scopes)
}

// Principal 是已验证的调用方身份。
type Principal struct {
	BusinessLine string
	// EndUser 为空且 BusinessLine 非空表示服务令牌：可访问该 BusinessLine 下所有 EndUser 的资源。
	EndUser string
	// Unrestricted 只用于 -auth none 的开发模式：信任请求中自报的身份。
	Unrestricted bool
	// Expires 是令牌到期时间，长连接在此刻断开；零值表示不过期。
	Expires      time.Time
	authzVersion uint64
	claims       *ExternalClaims
	verified     *verifiedIdentity
}

// AuthzVersion 返回签发或核验此身份时绑定的热更新授权版本号（0 表示静态未版本化）。
func (p Principal) AuthzVersion() uint64 { return p.authzVersion }

// WithAuthzVersion 返回绑定指定授权版本的 Principal 副本。
func (p Principal) WithAuthzVersion(v uint64) Principal {
	p.authzVersion = v
	return p
}

// AuthzVersionChecker 校验身份在当前最新授权版本下是否仍然有效（防热更新期间跨版本交错与撤销密钥继续放行）。
type AuthzVersionChecker interface {
	IsAuthzCurrent(p Principal) bool
}

// ExternalClaims 返回经认证器核验的不可变外部声明指针（可能为 nil）。
func (p Principal) ExternalClaims() *ExternalClaims { return p.claims }

// WithClaims 返回挂载指定不可变外部声明的 Principal 副本。
func (p Principal) WithClaims(c *ExternalClaims) Principal {
	p.claims = c
	return p
}

// WithExternalClaims 返回挂载经核验外部声明的 Principal 副本。
func (p Principal) WithExternalClaims(subject, clientID, identityDomain string, scopes []string) Principal {
	p.claims = NewExternalClaims(subject, clientID, identityDomain, scopes)
	return p
}

func (p Principal) Subject() string        { return p.claims.Subject() }
func (p Principal) ClientID() string       { return p.claims.ClientID() }
func (p Principal) IdentityDomain() string { return p.claims.IdentityDomain() }
func (p Principal) Scopes() []string       { return p.claims.Scopes() }

type verifiedIdentity struct {
	issuer                any
	businessLine, endUser string
	expires               time.Time
	claims                *ExternalClaims
	operationIssued       atomic.Bool
}

// ExternalVerifier 将外部 spi/auth.Authenticator 适配为可签发受信任 verifiedIdentity 的 Verifier，
// 保持 OperationPrincipal 与 ClaimOperation 的防伪造不变量。
type ExternalVerifier struct {
	verify func(ctx context.Context, token string) (Principal, error)
}

// NewExternalVerifier 构造可被 OperationPrincipal 识别的外部身份校验器。
func NewExternalVerifier(fn func(ctx context.Context, token string) (Principal, error)) *ExternalVerifier {
	return &ExternalVerifier{verify: fn}
}

func (v *ExternalVerifier) Verify(ctx context.Context, token string) (Principal, error) {
	if v == nil || v.verify == nil {
		return Principal{}, ErrUnauthenticated
	}
	p, err := v.verify(ctx, token)
	if err != nil {
		return Principal{}, err
	}
	if !p.Unrestricted && p.BusinessLine == "" {
		return Principal{}, ErrUnauthenticated
	}
	p.verified = &verifiedIdentity{
		issuer:       v,
		businessLine: p.BusinessLine,
		endUser:      p.EndUser,
		expires:      p.Expires,
		claims:       p.claims,
	}
	return p, nil
}

// Service 报告 p 是否为服务令牌。零值 Principal 不视为服务令牌。
func (p Principal) Service() bool { return !p.Unrestricted && p.BusinessLine != "" && p.EndUser == "" }

// Allows 报告 p 能否访问属于 (businessLine, endUser) 的资源。
func (p Principal) Allows(businessLine, endUser string) bool {
	if p.Unrestricted {
		return true
	}
	return p.BusinessLine != "" && p.BusinessLine == businessLine && (p.EndUser == "" || p.EndUser == endUser)
}

// ErrUnauthenticated 表示令牌缺失或无效。
var ErrUnauthenticated = tracing.NewError("unauthenticated", "unauthenticated")

type Verifier interface {
	Verify(ctx context.Context, token string) (Principal, error)
}

// Insecure 不校验令牌，所有调用方都是 Unrestricted；只允许在回环地址上使用。
type Insecure struct{}

func (Insecure) Verify(ctx context.Context, _ string) (Principal, error) {
	if err := ctx.Err(); err != nil {
		return Principal{}, err
	}
	return Principal{Unrestricted: true, verified: &verifiedIdentity{}}, nil
}

// Key 是业务线登记的一把公钥。
type Key struct {
	KID string `yaml:"kid"`
	// Alg 是该密钥唯一接受的签名算法：EdDSA、ES256 或 RS256。
	Alg       string `yaml:"alg"`
	PublicKey string `yaml:"public_key"`
}

// BusinessLine 是一条业务线的鉴权配置（businesslines/*.yaml）。
type BusinessLine struct {
	Name string `yaml:"name"`
	// Issuer 声明该业务线签发 JWT 所使用的 iss 声明；为空时默认等于 Name，
	// 非空时支持标准 OIDC HTTPS Issuer URL（例如 https://accounts.example.com），解耦内部业务线名与外部身份提供方标识。
	Issuer string `yaml:"issuer,omitempty"`
	// IdentityDomain 声明该业务线所属的租户身份域，用于隔离不同业务线的 EndUser 身份空间；
	// 为空表示独占身份域，不与任何其他业务线共享。
	IdentityDomain string `yaml:"identity_domain,omitempty"`
	Keys           []Key  `yaml:"keys"`
	// JWKSURL 指定业务线 HTTPS 公钥发现端点（与 Keys 互补，受限超时与周期刷新）。
	JWKSURL string `yaml:"jwks_url,omitempty"`
	// MaxTTL 是令牌允许的最长有效期，默认 1 小时。
	MaxTTL time.Duration `yaml:"max_ttl"`
	// Retention 是该业务线 Session 的保留策略。
	Retention lifecycle.Retention `yaml:"retention"`
	// SessionCreationServiceOnly 为 true 时，禁止用户令牌通过 HTTP 或双工通道自建 Session，仅服务令牌可创建。
	SessionCreationServiceOnly bool `yaml:"session_creation_service_only,omitempty"`
	// ClientRoutes 限制端侧用户令牌可访问的路由能力组；未配置时兼容旧行为，配置后采用默认拒绝（Fail-closed）白名单。
	ClientRoutes ClientRouteSettings `yaml:"client_routes,omitempty"`
}

// LoadDir 读取 dir 下所有 *.yaml 业务线配置。
func LoadDir(dir string) ([]BusinessLine, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	var out []BusinessLine
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		bl, err := parseBusinessLine(f, b)
		if err != nil {
			return nil, err
		}
		out = append(out, bl)
	}
	return out, nil
}

// LoadEntries 从内存条目映射（文件名 → YAML 内容）加载业务线配置，供通用 ConfigSource 使用。
func LoadEntries(entries map[string][]byte) ([]BusinessLine, error) {
	names := make([]string, 0, len(entries))
	for name := range entries {
		ext := strings.ToLower(filepath.Ext(name))
		if ext != ".yaml" && ext != ".yml" {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]BusinessLine, 0, len(names))
	for _, name := range names {
		bl, err := parseBusinessLine(name, entries[name])
		if err != nil {
			return nil, err
		}
		out = append(out, bl)
	}
	return out, nil
}

func parseBusinessLine(label string, b []byte) (BusinessLine, error) {
	var bl BusinessLine
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(&bl); err != nil && !errors.Is(err, io.EOF) {
		return BusinessLine{}, fmt.Errorf("%s: %w", label, err)
	}
	if err := bl.ClientRoutes.Validate(); err != nil {
		return BusinessLine{}, fmt.Errorf("%s: %w", label, err)
	}
	if err := validateIssuer(bl.Issuer); err != nil {
		return BusinessLine{}, fmt.Errorf("%s: %w", label, err)
	}
	if err := validateIdentityDomain(bl.IdentityDomain); err != nil {
		return BusinessLine{}, fmt.Errorf("%s: %w", label, err)
	}
	if err := validateJWKSURL(bl.JWKSURL); err != nil {
		return BusinessLine{}, fmt.Errorf("%s: %w", label, err)
	}
	if err := bl.Retention.Validate(); err != nil {
		return BusinessLine{}, fmt.Errorf("%s: %w", label, err)
	}
	return bl, nil
}

// validateIdentityDomain 校验业务线的身份域声明：为空表示独占身份域；
// 非空时不得含空白或控制字符，避免前后空格或不可见字符导致意外隔离或误配。
var ErrIdentityDomain = tracing.NewError("auth_invalid_identity_domain", "identity_domain must not contain whitespace or control characters")

func validateIdentityDomain(domain string) error {
	if strings.ContainsFunc(domain, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return ErrIdentityDomain
	}
	return nil
}

// validateIssuer 校验可选的 OIDC Issuer 声明：为空时默认等于业务线 Name；
// 若包含 URL scheme（"://"），强制要求为不含 userinfo 或 fragment 的合法 HTTPS URL。
func validateIssuer(raw string) error {
	if raw == "" {
		return nil
	}
	if strings.ContainsFunc(raw, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return errors.New("issuer must not contain whitespace or control characters")
	}
	if strings.Contains(raw, "://") {
		if err := validateHTTPSURL(raw, "issuer"); err != nil {
			return err
		}
	}
	return nil
}

// MaxTTLLimit 是任何业务线可配置的 max_ttl 上限：令牌不可吊销，有效期必须短。
const MaxTTLLimit = 24 * time.Hour

// Leeway 是允许的时钟偏差。
const Leeway = time.Minute

type verifyKey struct {
	businessLine string
	issuer       string
	alg          string
	pub          any
	maxTTL       time.Duration
}

// JWT 校验业务线签发的令牌。
type JWT struct {
	audience   string
	clock      clock.Clock
	keys       map[string]*verifyKey
	jwksClient *http.Client
	jwksLines  []jwksSource
	refreshMu  sync.Mutex
	remote     atomic.Pointer[map[string]*verifyKey]
}

// NewJWT 由业务线配置构造校验器；audience 是本部署的标识，令牌的 aud 必须包含它。
func NewJWT(audience string, c clock.Clock, lines ...BusinessLine) (*JWT, error) {
	if audience == "" {
		return nil, errors.New("auth: audience is required")
	}
	v := &JWT{audience: audience, clock: c, keys: map[string]*verifyKey{}}
	names := map[string]bool{}
	for _, bl := range lines {
		if bl.Name == "" || names[bl.Name] {
			return nil, fmt.Errorf("auth: business line name %q missing or duplicated", bl.Name)
		}
		if err := validateIssuer(bl.Issuer); err != nil {
			return nil, fmt.Errorf("auth: business line %s: %w", bl.Name, err)
		}
		if err := validateIdentityDomain(bl.IdentityDomain); err != nil {
			return nil, fmt.Errorf("auth: business line %s: %w", bl.Name, err)
		}
		if err := validateJWKSURL(bl.JWKSURL); err != nil {
			return nil, fmt.Errorf("auth: business line %s: %w", bl.Name, err)
		}
		names[bl.Name] = true
		issuer := bl.Issuer
		if issuer == "" {
			issuer = bl.Name
		}
		ttl := bl.MaxTTL
		if ttl == 0 {
			ttl = time.Hour
		}
		if ttl < 0 || ttl > MaxTTLLimit {
			return nil, fmt.Errorf("auth: business line %s: max_ttl must be in (0, %s]", bl.Name, MaxTTLLimit)
		}
		for _, k := range bl.Keys {
			if k.KID == "" || v.keys[k.KID] != nil {
				return nil, fmt.Errorf("auth: business line %s: kid %q missing or duplicated", bl.Name, k.KID)
			}
			pub, err := parsePublicKey(k.Alg, k.PublicKey)
			if err != nil {
				return nil, fmt.Errorf("auth: business line %s key %s: %w", bl.Name, k.KID, err)
			}
			v.keys[k.KID] = &verifyKey{businessLine: bl.Name, issuer: issuer, alg: k.Alg, pub: pub, maxTTL: ttl}
		}
		if bl.JWKSURL != "" {
			v.jwksLines = append(v.jwksLines, jwksSource{businessLine: bl.Name, issuer: issuer, url: bl.JWKSURL, maxTTL: ttl})
		}
	}
	return v, nil
}

// parsePublicKey 解析 PEM 公钥，并要求密钥类型与算法一致，防止算法混淆。
func parsePublicKey(alg, pemText string) (any, error) {
	block, _ := pem.Decode([]byte(pemText))
	if block == nil {
		return nil, errors.New("public_key is not PEM")
	}
	pub, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	switch k := pub.(type) {
	case ed25519.PublicKey:
		if alg == "EdDSA" {
			return k, nil
		}
	case *ecdsa.PublicKey:
		if alg == "ES256" && k.Curve == elliptic.P256() {
			return k, nil
		}
	case *rsa.PublicKey:
		if alg == "RS256" && k.N.BitLen() >= 2048 {
			return k, nil
		}
	}
	return nil, fmt.Errorf("key type %T does not match alg %q (EdDSA | ES256 with P-256 | RS256 ≥ 2048 bit)", pub, alg)
}

type claims struct {
	// Scope 是 "user"（默认）或 "service"。
	Scope string `json:"scope,omitempty"`
	jwt.RegisteredClaims
}

const (
	ScopeUser    = "user"
	ScopeService = "service"
)

func (v *JWT) Verify(ctx context.Context, token string) (Principal, error) {
	if err := ctx.Err(); err != nil {
		return Principal{}, err
	}
	var c claims
	var key *verifyKey
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{"EdDSA", "ES256", "RS256"}),
		jwt.WithAudience(v.audience),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(Leeway),
		jwt.WithTimeFunc(v.clock.Now),
	)
	_, err := parser.ParseWithClaims(token, &c, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		key = v.lookupKey(kid)
		if key == nil {
			return nil, fmt.Errorf("unknown kid %q", kid)
		}
		if t.Method.Alg() != key.alg {
			return nil, fmt.Errorf("alg %s not allowed for kid %s", t.Method.Alg(), kid)
		}
		return key.pub, nil
	})
	if err != nil {
		return Principal{}, fmt.Errorf("%w: %w", ErrUnauthenticated, err)
	}
	switch {
	case c.Issuer != key.issuer:
		return Principal{}, fmt.Errorf("%w: issuer %q does not own the signing key", ErrUnauthenticated, c.Issuer)
	case c.IssuedAt == nil:
		return Principal{}, fmt.Errorf("%w: iat is required", ErrUnauthenticated)
	case c.ExpiresAt.Sub(c.IssuedAt.Time) > key.maxTTL:
		return Principal{}, fmt.Errorf("%w: token lifetime exceeds %s", ErrUnauthenticated, key.maxTTL)
	}
	p := Principal{BusinessLine: key.businessLine, EndUser: c.Subject, Expires: c.ExpiresAt.Time}
	switch c.Scope {
	case "", ScopeUser:
		if c.Subject == "" {
			return Principal{}, fmt.Errorf("%w: user token without sub", ErrUnauthenticated)
		}
	case ScopeService:
		if c.Subject != "" {
			return Principal{}, fmt.Errorf("%w: service token must not have sub", ErrUnauthenticated)
		}
	default:
		return Principal{}, fmt.Errorf("%w: unknown scope %q", ErrUnauthenticated, c.Scope)
	}
	p.verified = &verifiedIdentity{issuer: v, businessLine: p.BusinessLine, endUser: p.EndUser, expires: p.Expires}
	return p, nil
}

type ctxKey struct{}

func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, ctxKey{}, p)
}

// FromContext 返回请求的调用方；未经 Middleware 的请求没有身份。
func FromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(ctxKey{}).(Principal)
	return p, ok
}

// BearerToken 取出 Authorization: Bearer 中的令牌。
func BearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if len(h) > 7 && strings.EqualFold(h[:7], "bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

func writeUnauthorized(w http.ResponseWriter, wwwAuth, msg string) {
	w.Header().Set("WWW-Authenticate", wwwAuth)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusUnauthorized)
	_ = json.NewEncoder(w).Encode(struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}{
		Error: msg,
		Code:  "unauthenticated",
	})
}

// Middleware 校验每个请求的令牌并把身份放入 context；失败时返回 401。
func Middleware(v Verifier, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := BearerToken(r)
		cur := v
		for {
			u, wrapped := cur.(VerifierUnwrapper)
			if !wrapped || u == nil {
				break
			}
			cur = u.UnwrapVerifier()
		}
		if _, insecure := cur.(Insecure); !insecure && token == "" {
			writeUnauthorized(w, "Bearer", "missing bearer token")
			return
		}
		p, err := v.Verify(r.Context(), token)
		if err != nil {
			writeUnauthorized(w, `Bearer error="invalid_token"`, "invalid token")
			return
		}
		next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), p)))
	})
}
