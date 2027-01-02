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
	"os"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/ruipengliu/yanshi/api/jcs"
)

// ErrStaleJWKS indicates that a previously loaded key set could not be refreshed in time.
var ErrStaleJWKS = errors.New("adapter: stale jwks snapshot")

const (
	// DefaultJWKSMaxAge limits trust in a cached JWKS snapshot.
	DefaultJWKSMaxAge = 5 * time.Minute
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

// StaticVerifier verifies Ed25519 proofs against an immutable snapshot of public keys.
type StaticVerifier struct {
	now             func() time.Time
	maxTTL          time.Duration
	keys            map[string]PublicKey
	executionMaxTTL time.Duration
	fingerprint     string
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
		now:             now,
		maxTTL:          maxTTL,
		executionMaxTTL: DefaultExecutionProofMaxTTL,
		keys:            make(map[string]PublicKey, len(keys)),
	}
	seenPub := make(map[[ed25519.PublicKeySize]byte]struct{}, len(keys))
	for _, k := range keys {
		if (k.Purpose != "step_token" && k.Purpose != PurposeApprovalProof && k.Purpose != PurposeExecutionProof) || !validText(k.Domain, k.KID) || len(k.PublicKey) != ed25519.PublicKeySize {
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
	set := JWKS{Keys: make([]JWK, 0, len(keys))}
	for _, k := range keys {
		set.Keys = append(set.Keys, JWK{Kty: "OKP", Crv: "Ed25519", Alg: "EdDSA", Use: "sig", KID: k.KID,
			X: base64.RawURLEncoding.EncodeToString(k.PublicKey), Purpose: k.Purpose, Domain: k.Domain})
	}
	sort.Slice(set.Keys, func(i, j int) bool { return set.Keys[i].KID < set.Keys[j].KID })
	raw, err := json.Marshal(set)
	if err != nil {
		return nil, err
	}
	v.fingerprint, err = jcs.ParamsSHA256(raw)
	if err != nil {
		return nil, err
	}
	return v, nil
}

// KeysetFingerprint validates the key set and hashes the JCS document sorted by kid.
func KeysetFingerprint(set JWKS) (string, error) {
	v, err := NewVerifierFromJWKS(nil, 0, set)
	if err != nil {
		return "", err
	}
	return v.KeysetSHA256(), nil
}

// KeysetSHA256 returns the canonical fingerprint of the public key snapshot.
func (v *StaticVerifier) KeysetSHA256() string { return v.fingerprint }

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

func proofKeyID(token string) (string, bool) {
	encoded, _, ok := strings.Cut(token, ".")
	if !ok {
		return "", false
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != encoded {
		return "", false
	}
	var hdr struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
		KID string `json:"kid"`
	}
	if decodeStrictObject(raw, &hdr) != nil || hdr.Alg != "EdDSA" || (hdr.Typ != "" && hdr.Typ != "JWT") || !validText(hdr.KID) {
		return "", false
	}
	return hdr.KID, true
}

func (v *StaticVerifier) verifySignature(token, domain, purpose string) ([]byte, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, ErrInvalidToken
	}
	payloadBytes, err := base64.RawURLEncoding.Strict().DecodeString(parts[1])
	if err != nil {
		return nil, ErrInvalidToken
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(parts[2])
	if err != nil || len(sig) != ed25519.SignatureSize {
		return nil, ErrInvalidToken
	}
	// Reject non-canonical base64url encodings.
	if base64.RawURLEncoding.EncodeToString(payloadBytes) != parts[1] ||
		base64.RawURLEncoding.EncodeToString(sig) != parts[2] {
		return nil, ErrInvalidToken
	}
	kid, ok := proofKeyID(token)
	if !ok {
		return nil, ErrInvalidToken
	}
	pub, ok := v.keys[kid]
	if !ok || pub.Purpose != purpose || pub.Domain != domain {
		return nil, ErrInvalidToken
	}
	signingInput := parts[0] + "." + parts[1]
	if !ed25519.Verify(pub.PublicKey, []byte(signingInput), sig) {
		return nil, ErrInvalidToken
	}
	return payloadBytes, nil
}

// VerifyApprovalProof validates an EdDSA JWT approval proof using only the Go standard library.
func (v *StaticVerifier) VerifyApprovalProof(token, domain string, b ApprovalProofBinding) (TokenLifetime, error) {
	if !validText(domain) || !b.valid() {
		return TokenLifetime{}, ErrInvalidToken
	}
	payloadBytes, err := v.verifySignature(token, domain, PurposeApprovalProof)
	if err != nil {
		return TokenLifetime{}, err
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
		// encoding/json matches fields case-insensitively, whereas protocol fields use only lowercase ASCII and digits.
		for _, r := range key {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '_' {
				return errors.New("invalid json key")
			}
		}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("duplicate key %q", key)
		}
		seen[key] = struct{}{}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return err
		}
		if bytes.Equal(skip, []byte("null")) {
			return errors.New("unexpected null")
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

	refreshMu       sync.Mutex
	mu              sync.RWMutex
	snapshot        *StaticVerifier
	fetched         time.Time
	lastAttempt     time.Time
	maxAge          time.Duration
	executionMaxTTL time.Duration
	refreshFailed   bool
}

// NewJWKSVerifier creates a verifier that loads public keys from /.well-known/yanshi-jwks.json.
func NewJWKSVerifier(jwksURL string, client *http.Client, now func() time.Time, maxTTL time.Duration) *JWKSVerifier {
	var hc http.Client
	if client != nil {
		hc = *client
	} else {
		hc = http.Client{Timeout: 5 * time.Second}
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if now == nil {
		now = time.Now
	}
	if maxTTL == 0 {
		maxTTL = DefaultApprovalProofMaxTTL
	}
	return &JWKSVerifier{
		jwksURL:         jwksURL,
		client:          &hc,
		now:             now,
		maxTTL:          maxTTL,
		minGap:          2 * time.Second,
		maxAge:          DefaultJWKSMaxAge,
		executionMaxTTL: DefaultExecutionProofMaxTTL,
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
	v.refreshFailed = true
	v.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.jwksURL, nil)
	if err != nil {
		return errors.New("adapter: invalid jwks request")
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return errors.New("adapter: jwks fetch failed")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("adapter: jwks http %d", resp.StatusCode)
	}
	next, err := readVerifier(resp.Body, v.now, v.maxTTL)
	if err != nil {
		return err
	}
	v.mu.Lock()
	next.executionMaxTTL = v.executionMaxTTL
	v.snapshot = next
	v.refreshFailed = false
	v.fetched = v.now()
	v.mu.Unlock()
	return nil
}

// SetMaxAge changes the maximum cache age. Zero disables age-based refresh.
func (v *JWKSVerifier) SetMaxAge(d time.Duration) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if d < 0 {
		d = DefaultJWKSMaxAge
	}
	v.maxAge = d
}

// SetExecutionProofMaxTTL tightens the execution proof lifetime limit.
// Non-positive values restore the default. The limit cannot exceed 60 seconds.
func (v *JWKSVerifier) SetExecutionProofMaxTTL(d time.Duration) {
	if d <= 0 || d > DefaultExecutionProofMaxTTL {
		d = DefaultExecutionProofMaxTTL
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.executionMaxTTL = d
	if v.snapshot != nil {
		next := *v.snapshot
		next.executionMaxTTL = d
		v.snapshot = &next
	}
}

// KeysetSHA256 returns the last loaded fingerprint, or an empty string before the first fetch.
func (v *JWKSVerifier) KeysetSHA256() string {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.snapshot == nil {
		return ""
	}
	return v.snapshot.KeysetSHA256()
}

func (v *JWKSVerifier) cached(kid string) (snap *StaticVerifier, stale, backoff bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	now := v.now()
	stale = v.snapshot != nil && v.maxAge > 0 && !now.Before(v.fetched.Add(v.maxAge))
	// Refresh immediately upon first expiry even if fetched recently; still reject stale snapshots during failure backoff.
	backoff = (!stale || v.refreshFailed) && !v.lastAttempt.IsZero() && now.Before(v.lastAttempt.Add(v.minGap))
	if !stale && v.snapshot != nil {
		if _, ok := v.snapshot.keys[kid]; ok {
			return v.snapshot, false, backoff
		}
	}
	return nil, stale, backoff
}

func (v *JWKSVerifier) snapshotFor(ctx context.Context, token string) (*StaticVerifier, error) {
	kid, ok := proofKeyID(token)
	if !ok {
		return nil, ErrInvalidToken
	}
	if snap, _, _ := v.cached(kid); snap != nil {
		return snap, nil
	}
	v.refreshMu.Lock()
	defer v.refreshMu.Unlock()
	snap, stale, backoff := v.cached(kid)
	if snap != nil {
		return snap, nil
	}
	if !backoff {
		refreshCtx := ctx
		if refreshCtx == nil {
			refreshCtx = context.Background()
		}
		refreshCtx, cancel := context.WithTimeout(refreshCtx, 5*time.Second)
		defer cancel()
		err := v.refreshLocked(refreshCtx)
		snap, stale, _ = v.cached(kid)
		if err != nil && !stale {
			return nil, err
		}
	}
	if stale {
		return nil, ErrStaleJWKS
	}
	if snap == nil {
		return nil, ErrInvalidToken
	}
	return snap, nil
}

// VerifyApprovalProof checks the proof against a fresh snapshot, refreshing once on a key miss.
func (v *JWKSVerifier) VerifyApprovalProof(token, domain string, binding ApprovalProofBinding) (TokenLifetime, error) {
	return v.VerifyApprovalProofContext(context.Background(), token, domain, binding)
}

// VerifyApprovalProofContext checks the proof against a fresh snapshot, propagating ctx on refresh.
func (v *JWKSVerifier) VerifyApprovalProofContext(ctx context.Context, token, domain string, binding ApprovalProofBinding) (TokenLifetime, error) {
	snap, err := v.snapshotFor(ctx, token)
	if err != nil {
		return TokenLifetime{}, err
	}
	return snap.VerifyApprovalProof(token, domain, binding)
}

// LoadVerifierFromJWKSFile loads a kernel public key snapshot and rejects private key fields.
func LoadVerifierFromJWKSFile(path string, now func() time.Time) (*StaticVerifier, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return readVerifier(f, now, 0)
}

func readVerifier(r io.Reader, now func() time.Time, ttl time.Duration) (*StaticVerifier, error) {
	body, err := io.ReadAll(io.LimitReader(r, (1<<20)+1))
	if err != nil || len(body) > 1<<20 {
		return nil, errors.New("adapter: jwks read failed")
	}
	var env struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if decodeStrictObject(body, &env) != nil || env.Keys == nil {
		return nil, errors.New("adapter: invalid public jwks")
	}
	set := JWKS{Keys: make([]JWK, len(env.Keys))}
	for i, item := range env.Keys {
		if decodeStrictObject(item, &set.Keys[i]) != nil {
			return nil, errors.New("adapter: invalid public jwk")
		}
	}
	return NewVerifierFromJWKS(now, ttl, set)
}
