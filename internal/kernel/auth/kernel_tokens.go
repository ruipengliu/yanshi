package auth

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/golang-jwt/jwt/v5"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrInvalidKernelToken 表示凭据的签名、范围、绑定或有效期校验失败。
var ErrInvalidKernelToken = tracing.NewError("invalid_kernel_token", "invalid kernel token")

// ErrApprovalExpired 仅表示签名和命令绑定均正确的过期审批。
var ErrApprovalExpired = fmt.Errorf("%w: expired approval", ErrInvalidKernelToken)

// ErrExecutionExpired 仅表示签名和绑定均正确的过期执行许可。
var ErrExecutionExpired = fmt.Errorf("%w: expired execution proof", ErrInvalidKernelToken)

// KernelTokenLifetime 确定凭据标识与有效期。线上 iat、exp 以 Unix 秒表示，jti 供调用方做防重。
type KernelTokenLifetime struct {
	JTI       string
	IssuedAt  time.Time
	ExpiresAt time.Time
}

// StepTokenBinding 绑定模型网关或受管只读查询的受众、执行和主体。
type StepTokenBinding struct {
	Audience     string
	ExecID       string
	ExecEpoch    uint64
	SessionID    string
	BusinessLine string
	EndUser      string
}

// ApprovalProofBinding 绑定一次批准的命令与展示投影。两个摘要均为十六进制 SHA-256 字符串。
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

type kernelTokenPolicy struct {
	clock                clock.Clock
	approvalProofMaxTTL  time.Duration
	executionProofMaxTTL time.Duration
}

func newKernelTokenPolicy(c clock.Clock, approvalProofMaxTTL time.Duration) (kernelTokenPolicy, error) {
	if approvalProofMaxTTL < 0 {
		return kernelTokenPolicy{}, errors.New("auth: approval proof max TTL must be positive")
	}
	if approvalProofMaxTTL == 0 {
		approvalProofMaxTTL = DefaultApprovalProofMaxTTL
	}
	if c == nil {
		c = clock.Real{}
	}
	return kernelTokenPolicy{clock: c, approvalProofMaxTTL: approvalProofMaxTTL, executionProofMaxTTL: DefaultExecutionProofMaxTTL}, nil
}

type kernelJWT struct {
	Purpose Purpose `json:"purpose"`
	Domain  string  `json:"domain"`
	// 直接读写整数秒，避免解析时取整掩盖超出上限的有效期。
	IAT *int64 `json:"iat"`
	EXP *int64 `json:"exp"`
	jwt.RegisteredClaims
}

func kernelNumericDate(seconds *int64) *jwt.NumericDate {
	if seconds == nil {
		return nil
	}
	return &jwt.NumericDate{Time: time.Unix(*seconds, 0)}
}

func (c kernelJWT) GetIssuedAt() (*jwt.NumericDate, error) { return kernelNumericDate(c.IAT), nil }
func (c kernelJWT) GetExpirationTime() (*jwt.NumericDate, error) {
	return kernelNumericDate(c.EXP), nil
}

type stepTokenJWT struct {
	kernelJWT
	ExecID       string  `json:"exec_id"`
	ExecEpoch    *uint64 `json:"exec_epoch"`
	SessionID    string  `json:"session_id"`
	BusinessLine string  `json:"business_line"`
	EndUser      string  `json:"end_user"`
}

type approvalProofJWT struct {
	kernelJWT
	EffectID          string  `json:"effect_id"`
	CapabilityVersion string  `json:"capability_version"`
	Resource          string  `json:"resource"`
	ParamsSHA256      string  `json:"params_sha256"`
	ProjectionSHA256  string  `json:"projection_sha256"`
	Approver          string  `json:"approver"`
	RevocationEpoch   *uint64 `json:"revocation_epoch"`
}

// 声明均按字段名精确匹配，并拒绝重复或未定义的字段，避免验签方对授权字段的解释不一致。
func (c *stepTokenJWT) UnmarshalJSON(data []byte) error {
	type wire stepTokenJWT
	return jsonv2.Unmarshal(data, (*wire)(c), jsonv2.RejectUnknownMembers(true))
}

func (c *approvalProofJWT) UnmarshalJSON(data []byte) error {
	type wire approvalProofJWT
	return jsonv2.Unmarshal(data, (*wire)(c), jsonv2.RejectUnknownMembers(true))
}

func validKernelText(values ...string) bool {
	for _, value := range values {
		if strings.TrimSpace(value) == "" || !utf8.ValidString(value) {
			return false
		}
	}
	return true
}

func validKernelDigest(value string) bool {
	if len(value) != hex.EncodedLen(sha256.Size) {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func (b StepTokenBinding) valid() bool {
	return validKernelText(b.Audience, b.ExecID, b.SessionID, b.BusinessLine, b.EndUser)
}

func (b ApprovalProofBinding) valid() bool {
	return validKernelText(b.Audience, b.EffectID, b.CapabilityVersion, b.Resource, b.Approver) &&
		validKernelDigest(b.ParamsSHA256) && validKernelDigest(b.ProjectionSHA256)
}

func (p kernelTokenPolicy) validLifetime(purpose Purpose, issued, expires time.Time) bool {
	if issued.IsZero() || !expires.After(issued) {
		return false
	}
	switch purpose {
	case PurposeApprovalProof:
		return expires.Sub(issued) <= p.approvalProofMaxTTL
	case PurposeExecutionProof:
		return expires.Sub(issued) <= p.executionProofMaxTTL
	default:
		return purpose == PurposeStepToken
	}
}

func (p kernelTokenPolicy) signingClaims(scope kernelScope, audience string, life KernelTokenLifetime) (kernelJWT, error) {
	now := p.clock.Now()
	iat, exp := life.IssuedAt.Unix(), life.ExpiresAt.Unix()
	if !scope.valid() || !validKernelText(life.JTI) || life.IssuedAt.After(now) ||
		!time.Unix(exp, 0).After(now) || !p.validLifetime(scope.purpose, life.IssuedAt, life.ExpiresAt) ||
		!p.validLifetime(scope.purpose, time.Unix(iat, 0), time.Unix(exp, 0)) {
		return kernelJWT{}, fmt.Errorf("%w: invalid scope, jti or lifetime", ErrInvalidKernelToken)
	}
	return kernelJWT{
		Purpose: scope.purpose, Domain: scope.domain, IAT: &iat, EXP: &exp,
		RegisteredClaims: jwt.RegisteredClaims{ID: life.JTI, Audience: jwt.ClaimStrings{audience}},
	}, nil
}

// SignStepToken 使用指定隔离域的步令牌密钥签发。
func (r *KernelKeyring) SignStepToken(domain string, b StepTokenBinding, life KernelTokenLifetime) (string, error) {
	if !b.valid() {
		return "", fmt.Errorf("%w: invalid step token binding", ErrInvalidKernelToken)
	}
	scope := kernelScope{PurposeStepToken, domain}
	c, err := r.policy.signingClaims(scope, b.Audience, life)
	if err != nil {
		return "", err
	}
	return r.sign(scope, stepTokenJWT{
		kernelJWT: c, ExecID: b.ExecID, ExecEpoch: &b.ExecEpoch, SessionID: b.SessionID,
		BusinessLine: b.BusinessLine, EndUser: b.EndUser,
	})
}

// SignApprovalProof 使用指定隔离域的审批密钥签发短期凭证。
func (r *KernelKeyring) SignApprovalProof(domain string, b ApprovalProofBinding, life KernelTokenLifetime) (string, error) {
	if !b.valid() {
		return "", fmt.Errorf("%w: invalid approval proof binding", ErrInvalidKernelToken)
	}
	scope := kernelScope{PurposeApprovalProof, domain}
	c, err := r.policy.signingClaims(scope, b.Audience, life)
	if err != nil {
		return "", err
	}
	return r.sign(scope, approvalProofJWT{
		kernelJWT: c, EffectID: b.EffectID, CapabilityVersion: b.CapabilityVersion, Resource: b.Resource,
		ParamsSHA256: b.ParamsSHA256, ProjectionSHA256: b.ProjectionSHA256, Approver: b.Approver,
		RevocationEpoch: &b.RevocationEpoch,
	})
}

func (r *KernelKeyring) sign(scope kernelScope, c jwt.Claims) (string, error) {
	if r.remote != nil {
		purpose := toKMSPurpose(scope.purpose)
		kid, err := r.remote.ActiveKID(context.Background(), purpose, scope.domain)
		if err != nil {
			return "", err
		}
		if !validKernelText(kid) {
			return "", errors.New("auth: remote kms returned invalid kid")
		}
		token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, c)
		token.Header["kid"] = kid
		signingInput, err := token.SigningString()
		if err != nil {
			return "", err
		}
		sig, err := r.remote.Sign(context.Background(), purpose, scope.domain, kid, []byte(signingInput))
		if err != nil {
			return "", err
		}
		if len(sig) != ed25519.SignatureSize {
			return "", errors.New("auth: remote kms returned invalid Ed25519 signature length")
		}
		return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	keys := r.buckets[scope]
	if !hasSigner(keys) {
		return "", errors.New("auth: no active kernel signing key in scope")
	}
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, c)
	token.Header["kid"] = keys[0].kid
	return token.SignedString(keys[0].private)
}

// VerifyStepToken 使用密钥环的当前公钥校验步令牌和调用方给定的所有绑定。
func (r *KernelKeyring) VerifyStepToken(token, domain string, expected StepTokenBinding) (KernelTokenLifetime, error) {
	return r.policy.verifyStepToken(r.lookup, token, domain, expected)
}

// VerifyApprovalProof 使用密钥环的当前公钥校验审批凭证和调用方给定的所有绑定。
func (r *KernelKeyring) VerifyApprovalProof(token, domain string, expected ApprovalProofBinding) (KernelTokenLifetime, error) {
	return r.policy.verifyApprovalProof(r.lookup, token, domain, expected)
}

// VerifyStepToken 使用公钥快照校验步令牌和调用方给定的所有绑定。
func (v *KernelVerifier) VerifyStepToken(token, domain string, expected StepTokenBinding) (KernelTokenLifetime, error) {
	return v.policy.verifyStepToken(v.lookup, token, domain, expected)
}

// VerifyApprovalProof 使用公钥快照校验审批凭证和调用方给定的所有绑定。
func (v *KernelVerifier) VerifyApprovalProof(token, domain string, expected ApprovalProofBinding) (KernelTokenLifetime, error) {
	return v.policy.verifyApprovalProof(v.lookup, token, domain, expected)
}

type kernelKeyLookup func(kernelScope, string) ed25519.PublicKey

func (p kernelTokenPolicy) parse(lookup kernelKeyLookup, token string, scope kernelScope, audience string, claims jwt.Claims) error {
	if !scope.valid() || !validKernelText(audience) {
		return ErrInvalidKernelToken
	}
	_, err := jwt.ParseWithClaims(token, claims, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		_, critical := t.Header["crit"]
		_, unencoded := t.Header["b64"]
		if t.Method != jwt.SigningMethodEdDSA || !validKernelText(kid) || critical || unencoded {
			return nil, ErrInvalidKernelToken
		}
		// 选钥以调用方给定的隔离域和用途为准。
		key := lookup(scope, kid)
		if key == nil {
			return nil, ErrInvalidKernelToken
		}
		return key, nil
	}, jwt.WithValidMethods([]string{kernelAlgorithm}), jwt.WithAudience(audience),
		jwt.WithExpirationRequired(), jwt.WithIssuedAt(), jwt.WithStrictDecoding(), jwt.WithTimeFunc(p.clock.Now))
	if err != nil {
		if scope.purpose == PurposeExecutionProof && errors.Is(err, jwt.ErrTokenExpired) {
			return ErrExecutionExpired
		}
		if scope.purpose == PurposeApprovalProof && errors.Is(err, jwt.ErrTokenExpired) {
			return ErrApprovalExpired
		}
		return ErrInvalidKernelToken
	}
	return nil
}

func (p kernelTokenPolicy) verifyClaims(c kernelJWT, scope kernelScope, audience string) (KernelTokenLifetime, error) {
	if c.Purpose != scope.purpose || c.Domain != scope.domain || len(c.Audience) != 1 || c.Audience[0] != audience ||
		!validKernelText(c.ID) || c.IAT == nil || c.EXP == nil || c.Issuer != "" || c.Subject != "" {
		return KernelTokenLifetime{}, ErrInvalidKernelToken
	}
	issued, expires := time.Unix(*c.IAT, 0), time.Unix(*c.EXP, 0)
	if !p.validLifetime(scope.purpose, issued, expires) {
		return KernelTokenLifetime{}, ErrInvalidKernelToken
	}
	return KernelTokenLifetime{JTI: c.ID, IssuedAt: issued, ExpiresAt: expires}, nil
}

func (p kernelTokenPolicy) verifyStepToken(lookup kernelKeyLookup, token, domain string, b StepTokenBinding) (KernelTokenLifetime, error) {
	scope := kernelScope{PurposeStepToken, domain}
	var c stepTokenJWT
	if !b.valid() || p.parse(lookup, token, scope, b.Audience, &c) != nil ||
		c.ExecID != b.ExecID || c.ExecEpoch == nil || *c.ExecEpoch != b.ExecEpoch ||
		c.SessionID != b.SessionID || c.BusinessLine != b.BusinessLine || c.EndUser != b.EndUser {
		return KernelTokenLifetime{}, ErrInvalidKernelToken
	}
	return p.verifyClaims(c.kernelJWT, scope, b.Audience)
}

func (p kernelTokenPolicy) verifyApprovalProof(lookup kernelKeyLookup, token, domain string, b ApprovalProofBinding) (KernelTokenLifetime, error) {
	scope := kernelScope{PurposeApprovalProof, domain}
	var c approvalProofJWT
	err := p.parse(lookup, token, scope, b.Audience, &c)
	if !b.valid() || (err != nil && !errors.Is(err, ErrApprovalExpired)) ||
		c.EffectID != b.EffectID || c.CapabilityVersion != b.CapabilityVersion || c.Resource != b.Resource ||
		c.ParamsSHA256 != b.ParamsSHA256 || c.ProjectionSHA256 != b.ProjectionSHA256 || c.Approver != b.Approver ||
		c.RevocationEpoch == nil || *c.RevocationEpoch != b.RevocationEpoch {
		return KernelTokenLifetime{}, ErrInvalidKernelToken
	}
	life, checkErr := p.verifyClaims(c.kernelJWT, scope, b.Audience)
	if checkErr != nil {
		return KernelTokenLifetime{}, checkErr
	}
	if err != nil {
		return KernelTokenLifetime{}, err
	}
	return life, nil
}
