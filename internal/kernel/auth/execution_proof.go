package auth

import (
	"encoding/base64"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ruipengliu/yanshi/api/jcs"
)

// ExecutionProofBinding 固定一次投递的命令、目的端、授权状态和精确截止时间。
type ExecutionProofBinding struct {
	Audience, BusinessLine, EndUser, SessionID, ExecID, EffectID                 string
	AdapterID, ReceiverID, Recipient, Resource, Operation                        string
	CapabilityID, CapabilityVersion, CanonicalizerVersion                        string
	ParamsSHA256, ProjectionSHA256, PolicyVersion, DataLabelsSHA256, ApprovalJTI string
	ProtocolVersion                                                              uint32
	DispatchEpoch, DeliveryNo, SessionSeq, RevocationEpoch                       uint64
	Deadline                                                                     time.Time
	ApprovalRequired                                                             bool
}

func (b ExecutionProofBinding) valid() bool {
	return b.ProtocolVersion == 1 && b.DispatchEpoch > 0 && b.DeliveryNo > 0 && !b.Deadline.IsZero() &&
		validKernelText(b.Audience, b.BusinessLine, b.EndUser, b.SessionID, b.ExecID, b.EffectID,
			b.AdapterID, b.ReceiverID, b.Recipient, b.Resource, b.Operation, b.CapabilityID, b.CapabilityVersion,
			b.CanonicalizerVersion, b.PolicyVersion) &&
		validKernelDigest(b.ParamsSHA256) && validKernelDigest(b.ProjectionSHA256) && validKernelDigest(b.DataLabelsSHA256) &&
		((b.ApprovalRequired && validKernelText(b.ApprovalJTI)) || (!b.ApprovalRequired && b.ApprovalJTI == ""))
}

// ComputeDataLabelsSHA256 对严格升序的标签数组计算 JCS 摘要，空集固定为 []。
func ComputeDataLabelsSHA256(labels []string) (string, error) {
	var prev string
	for i, label := range labels {
		if label == "" || !utf8.ValidString(label) || (i > 0 && prev >= label) {
			return "", ErrInvalidKernelToken
		}
		prev = label
	}
	if labels == nil {
		labels = []string{}
	}
	raw, err := json.Marshal(labels)
	if err != nil {
		return "", err
	}
	return jcs.ParamsSHA256(raw)
}

type executionProofJWT struct {
	kernelJWT
	ProtocolVersion      *uint32 `json:"protocol_version"`
	BusinessLine         string  `json:"business_line"`
	EndUser              string  `json:"end_user"`
	SessionID            string  `json:"session_id"`
	ExecID               string  `json:"exec_id"`
	EffectID             string  `json:"effect_id"`
	AdapterID            string  `json:"adapter_id"`
	ReceiverID           string  `json:"receiver_id"`
	Recipient            string  `json:"recipient"`
	Resource             string  `json:"resource"`
	Operation            string  `json:"operation"`
	CapabilityID         string  `json:"capability_id"`
	CapabilityVersion    string  `json:"capability_version"`
	CanonicalizerVersion string  `json:"canonicalizer_version"`
	ParamsSHA256         string  `json:"params_sha256"`
	ProjectionSHA256     string  `json:"projection_sha256"`
	PolicyVersion        string  `json:"policy_version"`
	DataLabelsSHA256     string  `json:"data_labels_sha256"`
	DispatchEpoch        *uint64 `json:"dispatch_epoch"`
	DeliveryNo           *uint64 `json:"delivery_no"`
	SessionSeq           *uint64 `json:"session_seq"`
	RevocationEpoch      *uint64 `json:"revocation_epoch"`
	DeadlineSeconds      *int64  `json:"deadline_seconds"`
	DeadlineNanos        *int32  `json:"deadline_nanos"`
	ApprovalRequired     *bool   `json:"approval_required"`
	ApprovalJTI          *string `json:"approval_jti"`
}

func (c executionProofJWT) matches(b ExecutionProofBinding) bool {
	nanos := b.Deadline.Nanosecond()
	return c.ProtocolVersion != nil && *c.ProtocolVersion == b.ProtocolVersion &&
		c.BusinessLine == b.BusinessLine && c.EndUser == b.EndUser && c.SessionID == b.SessionID &&
		c.ExecID == b.ExecID && c.EffectID == b.EffectID && c.AdapterID == b.AdapterID && c.ReceiverID == b.ReceiverID &&
		c.Recipient == b.Recipient && c.Resource == b.Resource && c.Operation == b.Operation &&
		c.CapabilityID == b.CapabilityID && c.CapabilityVersion == b.CapabilityVersion &&
		c.CanonicalizerVersion == b.CanonicalizerVersion && c.ParamsSHA256 == b.ParamsSHA256 &&
		c.ProjectionSHA256 == b.ProjectionSHA256 && c.PolicyVersion == b.PolicyVersion && c.DataLabelsSHA256 == b.DataLabelsSHA256 &&
		c.DispatchEpoch != nil && *c.DispatchEpoch == b.DispatchEpoch && c.DeliveryNo != nil && *c.DeliveryNo == b.DeliveryNo &&
		c.SessionSeq != nil && *c.SessionSeq == b.SessionSeq && c.RevocationEpoch != nil && *c.RevocationEpoch == b.RevocationEpoch &&
		c.DeadlineSeconds != nil && *c.DeadlineSeconds == b.Deadline.Unix() &&
		c.DeadlineNanos != nil && nanos >= 0 && nanos <= math.MaxInt32 && *c.DeadlineNanos == int32(nanos) &&
		c.ApprovalRequired != nil && *c.ApprovalRequired == b.ApprovalRequired && c.ApprovalJTI != nil && *c.ApprovalJTI == b.ApprovalJTI
}

func (c *executionProofJWT) UnmarshalJSON(data []byte) error {
	type wire executionProofJWT
	return jsonv2.Unmarshal(data, (*wire)(c), jsonv2.RejectUnknownMembers(true))
}

// SignExecutionProof 只使用执行许可密钥，许可有效期不得超出本次命令截止时间。
func (r *KernelKeyring) SignExecutionProof(domain string, b ExecutionProofBinding, life KernelTokenLifetime) (string, error) {
	if !b.valid() || life.ExpiresAt.Unix() > b.Deadline.Unix() || life.ExpiresAt.After(b.Deadline) {
		return "", ErrInvalidKernelToken
	}
	scope := kernelScope{PurposeExecutionProof, domain}
	claims, err := r.policy.signingClaims(scope, b.Audience, life)
	if err != nil {
		return "", err
	}
	rawNanos := b.Deadline.Nanosecond()
	if rawNanos < 0 || rawNanos > math.MaxInt32 {
		return "", ErrInvalidKernelToken
	}
	sec, nanos := b.Deadline.Unix(), int32(rawNanos)
	return r.sign(scope, executionProofJWT{
		kernelJWT: claims, ProtocolVersion: &b.ProtocolVersion, BusinessLine: b.BusinessLine, EndUser: b.EndUser,
		SessionID: b.SessionID, ExecID: b.ExecID, EffectID: b.EffectID, AdapterID: b.AdapterID, ReceiverID: b.ReceiverID,
		Recipient: b.Recipient, Resource: b.Resource, Operation: b.Operation, CapabilityID: b.CapabilityID,
		CapabilityVersion: b.CapabilityVersion, CanonicalizerVersion: b.CanonicalizerVersion,
		ParamsSHA256: b.ParamsSHA256, ProjectionSHA256: b.ProjectionSHA256, PolicyVersion: b.PolicyVersion,
		DataLabelsSHA256: b.DataLabelsSHA256, DispatchEpoch: &b.DispatchEpoch, DeliveryNo: &b.DeliveryNo,
		SessionSeq: &b.SessionSeq, RevocationEpoch: &b.RevocationEpoch, DeadlineSeconds: &sec, DeadlineNanos: &nanos,
		ApprovalRequired: &b.ApprovalRequired, ApprovalJTI: &b.ApprovalJTI,
	})
}

// VerifyExecutionProof 使用当前密钥环核对执行许可及全部投递绑定。
func (r *KernelKeyring) VerifyExecutionProof(token, domain string, expected ExecutionProofBinding) (KernelTokenLifetime, error) {
	return r.policy.verifyExecutionProof(r.lookup, token, domain, expected)
}

// VerifyExecutionProof 使用静态公钥快照核对执行许可及全部投递绑定。
func (v *KernelVerifier) VerifyExecutionProof(token, domain string, expected ExecutionProofBinding) (KernelTokenLifetime, error) {
	return v.policy.verifyExecutionProof(v.lookup, token, domain, expected)
}

// JWT 库用 map 读取头部，预先排除重复字段、扩展头和非规范编码。
func validExecutionHeader(token string) bool {
	header, _, ok := strings.Cut(token, ".")
	if !ok || strings.ContainsAny(token, "\r\n") {
		return false
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(header)
	var h struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
		KID string `json:"kid"`
	}
	return err == nil && jsonv2.Unmarshal(raw, &h, jsonv2.RejectUnknownMembers(true)) == nil &&
		h.Alg == kernelAlgorithm && (h.Typ == "" || h.Typ == "JWT") && validKernelText(h.KID)
}

func (p kernelTokenPolicy) verifyExecutionProof(lookup kernelKeyLookup, token, domain string, b ExecutionProofBinding) (KernelTokenLifetime, error) {
	if !b.valid() || !validExecutionHeader(token) {
		return KernelTokenLifetime{}, ErrInvalidKernelToken
	}
	scope := kernelScope{PurposeExecutionProof, domain}
	var c executionProofJWT
	err := p.parse(lookup, token, scope, b.Audience, &c)
	if (err != nil && !errors.Is(err, ErrExecutionExpired)) || c.NotBefore != nil || !c.matches(b) {
		return KernelTokenLifetime{}, ErrInvalidKernelToken
	}
	life, checkErr := p.verifyClaims(c.kernelJWT, scope, b.Audience)
	if checkErr != nil || life.ExpiresAt.Unix() > b.Deadline.Unix() || life.IssuedAt.After(p.clock.Now()) {
		return KernelTokenLifetime{}, ErrInvalidKernelToken
	}
	if err != nil {
		return KernelTokenLifetime{}, err
	}
	return life, nil
}
