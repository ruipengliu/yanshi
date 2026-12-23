package adapter

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	// PurposeApprovalProof is the kernel token purpose reserved for approval proofs.
	PurposeApprovalProof = "approval_proof"
	// DefaultApprovalProofMaxTTL matches the kernel's maximum approval proof lifetime.
	DefaultApprovalProofMaxTTL = 5 * time.Minute
)

// ErrInvalidToken indicates that a kernel approval proof failed signature, scope, binding, or lifetime checks.
var ErrInvalidToken = errors.New("adapter: invalid kernel approval proof")

// ErrApprovalExpired indicates that a properly signed and bound approval proof has expired.
var ErrApprovalExpired = fmt.Errorf("%w: expired approval", ErrInvalidToken)

// JWK represents an RFC 7517 / RFC 8037 Ed25519 public key published by the kernel JWKS endpoint.
type JWK struct {
	Kty     string `json:"kty"`
	Crv     string `json:"crv"`
	Alg     string `json:"alg"`
	Use     string `json:"use"`
	KID     string `json:"kid"`
	X       string `json:"x"`
	Purpose string `json:"yanshi_purpose"`
	Domain  string `json:"yanshi_domain"`
}

// JWKS represents a JSON Web Key Set returned by /.well-known/yanshi-jwks.json.
type JWKS struct {
	Keys []JWK `json:"keys"`
}

// PublicKey is a parsed Ed25519 verification key scoped to a single purpose and isolation domain.
type PublicKey struct {
	Purpose   string
	Domain    string
	KID       string
	PublicKey ed25519.PublicKey
}

// TokenLifetime holds the verified proof identifier and validity window.
type TokenLifetime struct {
	JTI       string
	IssuedAt  time.Time
	ExpiresAt time.Time
}

// ApprovalProofBinding contains the exact claims that an approval proof must match.
type ApprovalProofBinding struct {
	Audience          string
	EffectID          string
	CapabilityVersion string
	Resource          string
	ParamsSHA256      string
	ProjectionSHA256  string
	Approver          string
	RevocationEpoch   uint64
}

// ProofVerifier verifies a kernel-issued Ed25519 approval proof against expected bindings.
type ProofVerifier interface {
	VerifyApprovalProof(token, domain string, binding ApprovalProofBinding) (TokenLifetime, error)
}

// StaticVerifier verifies Ed25519 approval proofs against an immutable snapshot of public keys.
type StaticVerifier struct {
	now    func() time.Time
	maxTTL time.Duration
	keys   map[string]PublicKey
}

// NewStaticVerifier constructs a verifier from explicit public keys.
func NewStaticVerifier(now func() time.Time, maxTTL time.Duration, keys ...PublicKey) (*StaticVerifier, error) {
	if maxTTL < 0 {
		return nil, errors.New("adapter: approval proof max TTL must be positive")
	}
	if maxTTL == 0 {
		maxTTL = DefaultApprovalProofMaxTTL
	}
	if now == nil {
		now = time.Now
	}
	v := &StaticVerifier{
		now:    now,
		maxTTL: maxTTL,
		keys:   make(map[string]PublicKey, len(keys)),
	}
	seenPub := make(map[[ed25519.PublicKeySize]byte]struct{}, len(keys))
	for _, k := range keys {
		if !validText(k.Purpose, k.Domain, k.KID) || len(k.PublicKey) != ed25519.PublicKeySize {
			return nil, errors.New("adapter: invalid kernel public key")
		}
		if _, dup := v.keys[k.KID]; dup {
			return nil, fmt.Errorf("adapter: duplicate kernel kid %q", k.KID)
		}
		fp := [ed25519.PublicKeySize]byte(k.PublicKey)
		if _, dup := seenPub[fp]; dup {
			return nil, errors.New("adapter: duplicate kernel public key material")
		}
		seenPub[fp] = struct{}{}
		k.PublicKey = bytes.Clone(k.PublicKey)
		v.keys[k.KID] = k
	}
	return v, nil
}

// NewVerifierFromJWKS constructs a StaticVerifier from a parsed kernel JWKS document.
func NewVerifierFromJWKS(now func() time.Time, maxTTL time.Duration, set JWKS) (*StaticVerifier, error) {
	keys := make([]PublicKey, 0, len(set.Keys))
	for _, k := range set.Keys {
		if k.Kty != "OKP" || k.Crv != "Ed25519" || k.Alg != "EdDSA" || k.Use != "sig" {
			return nil, fmt.Errorf("adapter: unsupported kernel JWK %q", k.KID)
		}
		pub, err := base64.RawURLEncoding.Strict().DecodeString(k.X)
		if err != nil || base64.RawURLEncoding.EncodeToString(pub) != k.X {
			return nil, fmt.Errorf("adapter: invalid kernel JWK %q public key encoding", k.KID)
		}
		keys = append(keys, PublicKey{
			Purpose:   k.Purpose,
			Domain:    k.Domain,
			KID:       k.KID,
			PublicKey: pub,
		})
	}
	return NewStaticVerifier(now, maxTTL, keys...)
}

// VerifyApprovalProof validates an EdDSA JWT approval proof using only the Go standard library.
func (v *StaticVerifier) VerifyApprovalProof(token, domain string, b ApprovalProofBinding) (TokenLifetime, error) {
	if !validText(domain) || !b.valid() {
		return TokenLifetime{}, ErrInvalidToken
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return TokenLifetime{}, ErrInvalidToken
	}
	headerBytes, err := base64.RawURLEncoding.Strict().DecodeString(parts[0])
	if err != nil {
		return TokenLifetime{}, ErrInvalidToken
	}
	payloadBytes, err := base64.RawURLEncoding.Strict().DecodeString(parts[1])
	if err != nil {
		return TokenLifetime{}, ErrInvalidToken
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(parts[2])
	if err != nil || len(sig) != ed25519.SignatureSize {
		return TokenLifetime{}, ErrInvalidToken
	}
	// Reject non-canonical base64url encodings.
	if base64.RawURLEncoding.EncodeToString(headerBytes) != parts[0] ||
		base64.RawURLEncoding.EncodeToString(payloadBytes) != parts[1] ||
		base64.RawURLEncoding.EncodeToString(sig) != parts[2] {
		return TokenLifetime{}, ErrInvalidToken
	}
	var hdr struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
		KID string `json:"kid"`
	}
	if err := decodeStrictObject(headerBytes, &hdr); err != nil {
		return TokenLifetime{}, ErrInvalidToken
	}
	if hdr.Alg != "EdDSA" || (hdr.Typ != "" && hdr.Typ != "JWT") || !validText(hdr.KID) {
		return TokenLifetime{}, ErrInvalidToken
	}
	pub, ok := v.keys[hdr.KID]
	if !ok || pub.Purpose != PurposeApprovalProof || pub.Domain != domain {
		return TokenLifetime{}, ErrInvalidToken
	}
	signingInput := parts[0] + "." + parts[1]
	if !ed25519.Verify(pub.PublicKey, []byte(signingInput), sig) {
		return TokenLifetime{}, ErrInvalidToken
	}
	var claims approvalProofClaims
	if err := decodeStrictObject(payloadBytes, &claims); err != nil {
		return TokenLifetime{}, ErrInvalidToken
	}
	aud, ok := parseAudience(claims.Aud)
	if !ok || len(aud) != 1 || aud[0] != b.Audience {
		return TokenLifetime{}, ErrInvalidToken
	}
	if claims.Purpose != PurposeApprovalProof || claims.Domain != domain ||
		!validText(claims.JTI) || claims.IAT == nil || claims.EXP == nil ||
		claims.Iss != "" || claims.Sub != "" {
		return TokenLifetime{}, ErrInvalidToken
	}
	if claims.EffectID != b.EffectID ||
		claims.CapabilityVersion != b.CapabilityVersion ||
		claims.Resource != b.Resource ||
		claims.ParamsSHA256 != b.ParamsSHA256 ||
		claims.ProjectionSHA256 != b.ProjectionSHA256 ||
		claims.Approver != b.Approver ||
		claims.RevocationEpoch == nil ||
		*claims.RevocationEpoch != b.RevocationEpoch {
		return TokenLifetime{}, ErrInvalidToken
	}
	issued := time.Unix(*claims.IAT, 0)
	expires := time.Unix(*claims.EXP, 0)
	if !expires.After(issued) || expires.Sub(issued) > v.maxTTL {
		return TokenLifetime{}, ErrInvalidToken
	}
	now := v.now()
	if now.Add(clockSkew).Before(issued) {
		return TokenLifetime{}, ErrInvalidToken
	}
	if !now.Before(expires) {
		return TokenLifetime{}, ErrApprovalExpired
	}
	return TokenLifetime{
		JTI:       claims.JTI,
		IssuedAt:  issued,
		ExpiresAt: expires,
	}, nil
}

type approvalProofClaims struct {
	Purpose           string          `json:"purpose"`
	Domain            string          `json:"domain"`
	IAT               *int64          `json:"iat"`
	EXP               *int64          `json:"exp"`
	JTI               string          `json:"jti"`
	Aud               json.RawMessage `json:"aud"`
	Iss               string          `json:"iss"`
	Sub               string          `json:"sub"`
	EffectID          string          `json:"effect_id"`
	CapabilityVersion string          `json:"capability_version"`
	Resource          string          `json:"resource"`
	ParamsSHA256      string          `json:"params_sha256"`
	ProjectionSHA256  string          `json:"projection_sha256"`
	Approver          string          `json:"approver"`
	RevocationEpoch   *uint64         `json:"revocation_epoch"`
}

func parseAudience(raw json.RawMessage) ([]string, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, false
	}
	if trimmed[0] == '"' {
		var single string
		if json.Unmarshal(trimmed, &single) != nil || !validText(single) {
			return nil, false
		}
		return []string{single}, true
	}
	if trimmed[0] == '[' {
		var list []string
		if json.Unmarshal(trimmed, &list) != nil || len(list) == 0 {
			return nil, false
		}
		for _, s := range list {
			if !validText(s) {
				return nil, false
			}
		}
		return list, true
	}
	return nil, false
}

// decodeStrictObject decodes a single JSON object while rejecting unknown members,
// duplicate keys, and trailing tokens (Go 1.24 compatible).
func decodeStrictObject(raw []byte, dst any) error {
	if !utf8.Valid(raw) {
		return errors.New("invalid utf-8")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return errors.New("expected json object")
	}
	seen := make(map[string]struct{})
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := keyTok.(string)
		if !ok {
			return errors.New("expected string key")
		}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("duplicate key %q", key)
		}
		seen[key] = struct{}{}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return err
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return err
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
		return errors.New("expected end of json object")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing json content")
	}
	strict := json.NewDecoder(bytes.NewReader(raw))
	strict.DisallowUnknownFields()
	if err := strict.Decode(dst); err != nil {
		return err
	}
	return nil
}

const clockSkew = 30 * time.Second

// JWKSVerifier fetches and caches the kernel's RFC 8037 Ed25519 JWKS endpoint.
type JWKSVerifier struct {
	jwksURL string
	client  *http.Client
	now     func() time.Time
	maxTTL  time.Duration
	minGap  time.Duration

	refreshMu   sync.Mutex
	mu          sync.RWMutex
	snapshot    *StaticVerifier
	fetched     time.Time
	lastAttempt time.Time
}

// NewJWKSVerifier creates a verifier that loads public keys from /.well-known/yanshi-jwks.json.
func NewJWKSVerifier(jwksURL string, client *http.Client, now func() time.Time, maxTTL time.Duration) *JWKSVerifier {
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	if now == nil {
		now = time.Now
	}
	if maxTTL == 0 {
		maxTTL = DefaultApprovalProofMaxTTL
	}
	return &JWKSVerifier{
		jwksURL: jwksURL,
		client:  client,
		now:     now,
		maxTTL:  maxTTL,
		minGap:  2 * time.Second,
	}
}

// Refresh fetches the latest JWKS snapshot from the configured endpoint.
func (v *JWKSVerifier) Refresh(ctx context.Context) error {
	v.refreshMu.Lock()
	defer v.refreshMu.Unlock()
	return v.refreshLocked(ctx)
}

func (v *JWKSVerifier) refreshLocked(ctx context.Context) error {
	v.mu.Lock()
	v.lastAttempt = v.now()
	v.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.jwksURL, nil)
	if err != nil {
		return errors.New("adapter: invalid jwks request")
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return errors.New("adapter: jwks fetch failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("adapter: jwks http %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return errors.New("adapter: jwks read failed")
	}
	var set JWKS
	if err := json.Unmarshal(body, &set); err != nil {
		return errors.New("adapter: invalid jwks json")
	}
	next, err := NewVerifierFromJWKS(v.now, v.maxTTL, set)
	if err != nil {
		return err
	}
	v.mu.Lock()
	v.snapshot = next
	v.fetched = v.now()
	v.mu.Unlock()
	return nil
}

// VerifyApprovalProof verifies token against the cached JWKS, refreshing once on miss or cold start.
func (v *JWKSVerifier) VerifyApprovalProof(token, domain string, binding ApprovalProofBinding) (TokenLifetime, error) {
	v.mu.RLock()
	snap := v.snapshot
	v.mu.RUnlock()
	if snap != nil {
		life, err := snap.VerifyApprovalProof(token, domain, binding)
		if err == nil || errors.Is(err, ErrApprovalExpired) {
			return life, err
		}
	}
	v.refreshMu.Lock()
	v.mu.RLock()
	snap = v.snapshot
	lastAttempt := v.lastAttempt
	v.mu.RUnlock()
	if snap != nil {
		if life, err := snap.VerifyApprovalProof(token, domain, binding); err == nil || errors.Is(err, ErrApprovalExpired) {
			v.refreshMu.Unlock()
			return life, err
		}
	}
	if lastAttempt.IsZero() || !v.now().Before(lastAttempt.Add(v.minGap)) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := v.refreshLocked(ctx)
		cancel()
		if err != nil {
			v.refreshMu.Unlock()
			return TokenLifetime{}, err
		}
	}
	v.mu.RLock()
	snap = v.snapshot
	v.mu.RUnlock()
	v.refreshMu.Unlock()
	if snap == nil {
		return TokenLifetime{}, ErrInvalidToken
	}
	return snap.VerifyApprovalProof(token, domain, binding)
}
