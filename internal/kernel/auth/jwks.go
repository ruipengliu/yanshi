package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	maxJWKSBytes        = 1 << 20
	defaultJWKSTimeout  = 5 * time.Second
	DefaultJWKSInterval = 5 * time.Minute
)

type jwksSource struct {
	businessLine string
	issuer       string
	url          string
	maxTTL       time.Duration
}

type jwkEntry struct {
	Kty string `json:"kty"`
	Crv string `json:"crv,omitempty"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	Use string `json:"use,omitempty"`
	X   string `json:"x,omitempty"`
	Y   string `json:"y,omitempty"`
	N   string `json:"n,omitempty"`
	E   string `json:"e,omitempty"`
}

func validateHTTPSURL(raw, field string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.ContainsAny(raw, "#\\") {
		return fmt.Errorf("%s must be a valid HTTPS URL without userinfo or fragment", field)
	}
	return nil
}

func validateJWKSURL(raw string) error {
	if raw == "" {
		return nil
	}
	return validateHTTPSURL(raw, "jwks_url")
}

// HasJWKS 报告是否至少有一条业务线配置了远程 JWKS 发现端点。
func (v *JWT) HasJWKS() bool { return v != nil && len(v.jwksLines) > 0 }

func (v *JWT) lookupKey(kid string) *verifyKey {
	if k := v.keys[kid]; k != nil {
		return k
	}
	if m := v.remote.Load(); m != nil {
		return (*m)[kid]
	}
	return nil
}

// SetJWKSClient 设置用于拉取业务线 JWKS 的 HTTP 客户端（默认 5s 超时、禁止重定向）。
func (v *JWT) SetJWKSClient(client *http.Client) {
	v.refreshMu.Lock()
	defer v.refreshMu.Unlock()
	if client == nil {
		v.jwksClient = nil
		return
	}
	c := *client
	if c.Timeout == 0 {
		c.Timeout = defaultJWKSTimeout
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	v.jwksClient = &c
}

// RefreshJWKS 从所有配置的业务线 JWKS 端点拉取公钥并原子替换；任一端点失败或发生跨业务线 kid 冲突时安全失败。
func (v *JWT) RefreshJWKS(ctx context.Context) error {
	if len(v.jwksLines) == 0 {
		return nil
	}
	v.refreshMu.Lock()
	defer v.refreshMu.Unlock()
	client := v.jwksClient
	if client == nil {
		client = &http.Client{
			Timeout:       defaultJWKSTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	next := make(map[string]*verifyKey)
	for _, src := range v.jwksLines {
		fetched, err := fetchBusinessLineJWKS(ctx, client, src)
		if err != nil {
			return fmt.Errorf("auth: jwks %s: %w", src.businessLine, err)
		}
		for kid, k := range fetched {
			if _, dupStatic := v.keys[kid]; dupStatic {
				return fmt.Errorf("auth: jwks %s: kid %q conflicts with static key", src.businessLine, kid)
			}
			if _, dupRemote := next[kid]; dupRemote {
				return fmt.Errorf("auth: jwks %s: kid %q duplicated across sources", src.businessLine, kid)
			}
			next[kid] = k
		}
	}
	v.remote.Store(&next)
	return nil
}

// StartJWKSRefresh 按固定周期后台刷新业务线 JWKS，直到 ctx 取消。
func (v *JWT) StartJWKSRefresh(ctx context.Context, interval time.Duration, onError func(error)) {
	if !v.HasJWKS() {
		return
	}
	if interval <= 0 {
		interval = DefaultJWKSInterval
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				rctx, cancel := context.WithTimeout(ctx, defaultJWKSTimeout)
				err := v.RefreshJWKS(rctx)
				cancel()
				if err != nil && ctx.Err() == nil && onError != nil {
					onError(err)
				}
			}
		}
	}()
}

func fetchBusinessLineJWKS(ctx context.Context, client *http.Client, src jwksSource) (map[string]*verifyKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src.url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBytes+1))
	if err != nil || len(raw) > maxJWKSBytes {
		return nil, errors.New("jwks body unreadable or too large")
	}
	var doc struct {
		Keys []jwkEntry `json:"keys"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	out := make(map[string]*verifyKey, len(doc.Keys))
	for _, entry := range doc.Keys {
		if entry.Use != "" && entry.Use != "sig" {
			continue
		}
		if entry.Kid == "" {
			return nil, errors.New("missing kid")
		}
		if out[entry.Kid] != nil {
			return nil, fmt.Errorf("duplicate kid %q", entry.Kid)
		}
		alg, pub, err := parseJWKPublicKey(entry)
		if err != nil {
			return nil, fmt.Errorf("kid %q: %w", entry.Kid, err)
		}
		out[entry.Kid] = &verifyKey{businessLine: src.businessLine, issuer: src.issuer, alg: alg, pub: pub, maxTTL: src.maxTTL}
	}
	return out, nil
}

func parseJWKPublicKey(e jwkEntry) (string, any, error) {
	switch e.Kty {
	case "OKP":
		if e.Crv != "Ed25519" || (e.Alg != "" && e.Alg != "EdDSA") {
			return "", nil, errors.New("unsupported OKP key or alg")
		}
		x, err := base64.RawURLEncoding.DecodeString(e.X)
		if err != nil || len(x) != ed25519.PublicKeySize {
			return "", nil, errors.New("invalid Ed25519 public key")
		}
		return "EdDSA", ed25519.PublicKey(x), nil
	case "EC":
		if e.Crv != "P-256" || (e.Alg != "" && e.Alg != "ES256") {
			return "", nil, errors.New("unsupported EC key or alg")
		}
		xb, err := base64.RawURLEncoding.DecodeString(e.X)
		if err != nil || len(xb) == 0 {
			return "", nil, errors.New("invalid P-256 X")
		}
		yb, err := base64.RawURLEncoding.DecodeString(e.Y)
		if err != nil || len(yb) == 0 {
			return "", nil, errors.New("invalid P-256 Y")
		}
		if len(xb) > 32 || len(yb) > 32 {
			return "", nil, errors.New("EC coordinate exceeds P-256 size")
		}
		var sec1 [1 + 64]byte
		sec1[0] = 0x04
		copy(sec1[1+32-len(xb):1+32], xb)
		copy(sec1[1+64-len(yb):1+64], yb)
		pub, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), sec1[:])
		if err != nil {
			return "", nil, errors.New("EC point not on P-256")
		}
		return "ES256", pub, nil
	case "RSA":
		if e.Alg != "" && e.Alg != "RS256" {
			return "", nil, errors.New("unsupported RSA alg")
		}
		nb, err := base64.RawURLEncoding.DecodeString(e.N)
		if err != nil || len(nb) == 0 {
			return "", nil, errors.New("invalid RSA modulus")
		}
		eb, err := base64.RawURLEncoding.DecodeString(e.E)
		if err != nil || len(eb) == 0 {
			return "", nil, errors.New("invalid RSA exponent")
		}
		n := new(big.Int).SetBytes(nb)
		eBig := new(big.Int).SetBytes(eb)
		if n.BitLen() < 2048 || !eBig.IsInt64() || eBig.Int64() < 3 || eBig.Int64() > math.MaxInt32 || eBig.Int64()%2 == 0 {
			return "", nil, errors.New("RSA key must be >= 2048 bits with valid odd exponent")
		}
		return "RS256", &rsa.PublicKey{N: n, E: int(eBig.Int64())}, nil
	default:
		return "", nil, fmt.Errorf("unsupported kty %q", e.Kty)
	}
}
