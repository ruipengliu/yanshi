package auth

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

// Purpose 是内核凭据的用途。
type Purpose string

const (
	PurposeStepToken            Purpose = "step_token"
	PurposeApprovalProof        Purpose = "approval_proof"
	PurposeExecutionProof       Purpose = "execution_proof"
	DefaultExecutionProofMaxTTL         = 60 * time.Second

	// DefaultApprovalProofMaxTTL 是审批凭证的默认最长有效期。
	DefaultApprovalProofMaxTTL = 5 * time.Minute
)

const kernelAlgorithm = "EdDSA"

type kernelScope struct {
	purpose Purpose
	domain  string
}

func (s kernelScope) valid() bool {
	return (s.purpose == PurposeStepToken || s.purpose == PurposeApprovalProof || s.purpose == PurposeExecutionProof) && validKernelText(s.domain)
}

type kernelSigningKey struct {
	kid     string
	private ed25519.PrivateKey
	public  ed25519.PublicKey
}

// KernelKeyring 按用途和隔离域管理签发密钥。同桶首把密钥签发，全部活跃密钥可验签。
type KernelKeyring struct {
	policy kernelTokenPolicy

	mu      sync.RWMutex
	buckets map[kernelScope][]kernelSigningKey
	// 下线后保留公钥和 kid 的登记，用于拒绝重新分配。
	seenKids   map[string]struct{}
	seenPublic map[[ed25519.PublicKeySize]byte]struct{}
}

// NewKernelKeyring 创建空密钥环。approvalProofMaxTTL 为零时使用默认上限。
func NewKernelKeyring(c clock.Clock, approvalProofMaxTTL time.Duration) (*KernelKeyring, error) {
	policy, err := newKernelTokenPolicy(c, approvalProofMaxTTL)
	if err != nil {
		return nil, err
	}
	return &KernelKeyring{
		policy:     policy,
		buckets:    make(map[kernelScope][]kernelSigningKey),
		seenKids:   make(map[string]struct{}),
		seenPublic: make(map[[ed25519.PublicKeySize]byte]struct{}),
	}, nil
}

// GenerateKey 在内存中生成一把独立密钥。已有签发密钥时，新密钥先加入验签集合。
func (r *KernelKeyring) GenerateKey(purpose Purpose, domain, kid string) error {
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	return r.addKey(kernelScope{purpose, domain}, kid, private)
}

// LoadPEM 从已挂载的 Secret 载入 PKCS#8 Ed25519 私钥，加入指定桶的验签集合。
func (r *KernelKeyring) LoadPEM(purpose Purpose, domain, kid string, data []byte) error {
	block, rest := pem.Decode(data)
	if block == nil || block.Type != "PRIVATE KEY" || len(bytes.TrimSpace(rest)) != 0 {
		return errors.New("auth: expected one PKCS#8 private key PEM block")
	}
	// 业务线开发密钥的自描述标记表示它属于独立的身份签发系统。
	if _, ok := block.Headers["business_line"]; ok {
		return errors.New("auth: business line private key cannot be loaded into the kernel keyring")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return fmt.Errorf("auth: parse kernel private key: %w", err)
	}
	private, ok := parsed.(ed25519.PrivateKey)
	if !ok {
		return errors.New("auth: expected an Ed25519 private key")
	}
	return r.addKey(kernelScope{purpose, domain}, kid, private)
}

// LoadPublicPEM 载入轮换窗口内仅用于验签的 PKIX 公钥。
func (r *KernelKeyring) LoadPublicPEM(purpose Purpose, domain, kid string, data []byte) error {
	block, rest := pem.Decode(data)
	if block == nil || block.Type != "PUBLIC KEY" || len(bytes.TrimSpace(rest)) != 0 {
		return errors.New("auth: expected one PKIX public key PEM block")
	}
	parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return err
	}
	key, ok := parsed.(ed25519.PublicKey)
	if !ok {
		return errors.New("auth: expected an Ed25519 public key")
	}
	return r.register(kernelScope{purpose, domain}, kid, nil, key)
}

// HasStepKeys 区分仅配置审批的部署与已启用步令牌签发的部署。
func (r *KernelKeyring) HasStepKeys() bool {
	return r.hasKeys(PurposeStepToken)
}

// HasExecutionKeys 检查是否持有任一隔离域的执行许可密钥。
func (r *KernelKeyring) HasExecutionKeys() bool {
	return r.hasKeys(PurposeExecutionProof)
}

func (r *KernelKeyring) hasKeys(purpose Purpose) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for scope := range r.buckets {
		if scope.purpose == purpose {
			return true
		}
	}
	return false
}

// CanSignStepToken 检查指定隔离域当前的步令牌签发者。轮换期仅用于验签的公钥不算。
func (r *KernelKeyring) CanSignStepToken(domain string) bool {
	return r.canSign(kernelScope{PurposeStepToken, domain})
}

// CanSignExecutionProof 检查当前签发密钥是否包含执行许可私钥。
func (r *KernelKeyring) CanSignExecutionProof(domain string) bool {
	return r.canSign(kernelScope{PurposeExecutionProof, domain})
}

func (r *KernelKeyring) canSign(scope kernelScope) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return hasSigner(r.buckets[scope])
}

func hasSigner(keys []kernelSigningKey) bool {
	return len(keys) > 0 && keys[0].private != nil
}

func (r *KernelKeyring) addKey(scope kernelScope, kid string, private ed25519.PrivateKey) error {
	return r.register(scope, kid, private, private.Public().(ed25519.PublicKey))
}

func (r *KernelKeyring) register(scope kernelScope, kid string, private ed25519.PrivateKey, public ed25519.PublicKey) error {
	if !scope.valid() || !validKernelText(kid) {
		return errors.New("auth: valid kernel key purpose, domain and kid are required")
	}
	fingerprint := [ed25519.PublicKeySize]byte(public)

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.seenKids[kid]; exists {
		return fmt.Errorf("auth: kernel kid %q already registered", kid)
	}
	if _, exists := r.seenPublic[fingerprint]; exists {
		return errors.New("auth: kernel key material already registered")
	}
	r.buckets[scope] = append(r.buckets[scope], kernelSigningKey{kid, private, public})
	r.seenKids[kid] = struct{}{}
	r.seenPublic[fingerprint] = struct{}{}
	return nil
}

// PromoteKey 切换签发密钥。在各验签进程取得新公钥后调用，旧密钥仍可验签。
func (r *KernelKeyring) PromoteKey(purpose Purpose, domain, kid string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := r.buckets[kernelScope{purpose, domain}]
	i := slices.IndexFunc(keys, func(key kernelSigningKey) bool { return key.kid == kid })
	if i < 0 {
		return fmt.Errorf("auth: unknown active kernel kid %q in scope", kid)
	}
	key := keys[i]
	copy(keys[1:i+1], keys[:i])
	keys[0] = key
	return nil
}

// RetireKey 从签发、验签与 JWKS 中下线指定 kid。下线首把后由下一把签发。
func (r *KernelKeyring) RetireKey(purpose Purpose, domain, kid string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	scope := kernelScope{purpose, domain}
	keys := r.buckets[scope]
	i := slices.IndexFunc(keys, func(key kernelSigningKey) bool { return key.kid == kid })
	if i < 0 {
		return fmt.Errorf("auth: unknown active kernel kid %q in scope", kid)
	}
	if len(keys) == 1 {
		delete(r.buckets, scope)
	} else {
		r.buckets[scope] = slices.Delete(keys, i, i+1)
	}
	return nil
}

func (r *KernelKeyring) lookup(scope kernelScope, kid string) ed25519.PublicKey {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, key := range r.buckets[scope] {
		if key.kid == kid {
			return key.public
		}
	}
	return nil
}

// KernelPublicKey 是可静态分发给验签进程的公钥及其适用范围。
type KernelPublicKey struct {
	Purpose   Purpose
	Domain    string
	KID       string
	PublicKey ed25519.PublicKey
}

// KernelVerifier 持有独立的公钥快照。轮换时由调用方从可信来源刷新快照。
type KernelVerifier struct {
	policy kernelTokenPolicy
	keys   map[string]KernelPublicKey
}

// NewKernelVerifier 使用静态公钥构造校验器。approvalProofMaxTTL 为零时使用默认上限。
func NewKernelVerifier(c clock.Clock, approvalProofMaxTTL time.Duration, keys ...KernelPublicKey) (*KernelVerifier, error) {
	policy, err := newKernelTokenPolicy(c, approvalProofMaxTTL)
	if err != nil {
		return nil, err
	}
	v := &KernelVerifier{policy: policy, keys: make(map[string]KernelPublicKey, len(keys))}
	seenPublic := make(map[[ed25519.PublicKeySize]byte]struct{}, len(keys))
	for _, key := range keys {
		if !(kernelScope{key.Purpose, key.Domain}).valid() || !validKernelText(key.KID) || len(key.PublicKey) != ed25519.PublicKeySize {
			return nil, errors.New("auth: invalid kernel public key")
		}
		if _, exists := v.keys[key.KID]; exists {
			return nil, fmt.Errorf("auth: duplicate kernel kid %q", key.KID)
		}
		fingerprint := [ed25519.PublicKeySize]byte(key.PublicKey)
		if _, exists := seenPublic[fingerprint]; exists {
			return nil, errors.New("auth: duplicate kernel public key material")
		}
		seenPublic[fingerprint] = struct{}{}
		key.PublicKey = bytes.Clone(key.PublicKey)
		v.keys[key.KID] = key
	}
	return v, nil
}

func (v *KernelVerifier) lookup(scope kernelScope, kid string) ed25519.PublicKey {
	key, ok := v.keys[kid]
	if !ok || key.Purpose != scope.purpose || key.Domain != scope.domain {
		return nil
	}
	return key.PublicKey
}

// JWK 按 RFC 7517 和 RFC 8037 表示一把 Ed25519 公钥及其适用范围。
type JWK struct {
	Kty     string  `json:"kty"`
	Crv     string  `json:"crv"`
	Alg     string  `json:"alg"`
	Use     string  `json:"use"`
	KID     string  `json:"kid"`
	X       string  `json:"x"`
	Purpose Purpose `json:"yanshi_purpose"`
	Domain  string  `json:"yanshi_domain"`
}

type JWKS struct {
	Keys []JWK `json:"keys"`
}

// JWKS 返回当前活跃公钥，按 kid 排序以便分发与对比变化。
func (r *KernelKeyring) JWKS() JWKS {
	r.mu.RLock()
	defer r.mu.RUnlock()
	set := JWKS{Keys: make([]JWK, 0)}
	for scope, keys := range r.buckets {
		for _, key := range keys {
			set.Keys = append(set.Keys, JWK{
				Kty: "OKP", Crv: "Ed25519", Alg: kernelAlgorithm, Use: "sig", KID: key.kid,
				X: base64.RawURLEncoding.EncodeToString(key.public), Purpose: scope.purpose, Domain: scope.domain,
			})
		}
	}
	sort.Slice(set.Keys, func(i, j int) bool { return set.Keys[i].KID < set.Keys[j].KID })
	return set
}

// NewKernelVerifierFromJWKS 从可信 JWKS 构造公钥快照。
func NewKernelVerifierFromJWKS(c clock.Clock, approvalProofMaxTTL time.Duration, set JWKS) (*KernelVerifier, error) {
	keys := make([]KernelPublicKey, 0, len(set.Keys))
	for _, key := range set.Keys {
		if key.Kty != "OKP" || key.Crv != "Ed25519" || key.Alg != kernelAlgorithm || key.Use != "sig" {
			return nil, fmt.Errorf("auth: unsupported kernel JWK %q", key.KID)
		}
		pub, err := base64.RawURLEncoding.Strict().DecodeString(key.X)
		if err != nil || base64.RawURLEncoding.EncodeToString(pub) != key.X {
			return nil, fmt.Errorf("auth: invalid kernel JWK %q public key encoding", key.KID)
		}
		keys = append(keys, KernelPublicKey{Purpose: key.Purpose, Domain: key.Domain, KID: key.KID, PublicKey: pub})
	}
	return NewKernelVerifier(c, approvalProofMaxTTL, keys...)
}

// JWKSHandler 在每次请求时读当前活跃公钥，使下线结果立即反映在端点上。
func (r *KernelKeyring) JWKSHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/jwk-set+json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(r.JWKS())
	})
}

// KeysetFingerprint 校验公钥集，按 kid 排序后计算整个 JWKS 的 JCS 摘要。
func KeysetFingerprint(set JWKS) (string, error) {
	if _, err := NewKernelVerifierFromJWKS(nil, 0, set); err != nil {
		return "", err
	}
	set.Keys = append([]JWK{}, set.Keys...)
	sort.Slice(set.Keys, func(i, j int) bool { return set.Keys[i].KID < set.Keys[j].KID })
	raw, err := json.Marshal(set)
	if err != nil {
		return "", err
	}
	return jcs.ParamsSHA256(raw)
}
