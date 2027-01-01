package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/ruipengliu/yanshi/api/jcs"
)

const (
	// PurposeExecutionProof identifies the key scope for per-delivery execution proofs.
	PurposeExecutionProof = "execution_proof"
	// DefaultExecutionProofMaxTTL limits each execution proof to one minute.
	DefaultExecutionProofMaxTTL = 60 * time.Second
)

// ErrExecutionExpired indicates that a correctly signed and bound execution proof has expired.
var ErrExecutionExpired = fmt.Errorf("%w: expired execution proof", ErrInvalidToken)

// ExecutionProofVerifier checks an execution proof against a trusted domain and binding.
type ExecutionProofVerifier interface {
	VerifyExecutionProof(token, domain string, binding ExecutionProofBinding) (TokenLifetime, error)
}

// ExecutionProofBinding identifies the command, delivery and authorization covered by a proof.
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
		validText(b.Audience, b.BusinessLine, b.EndUser, b.SessionID, b.ExecID, b.EffectID,
			b.AdapterID, b.ReceiverID, b.Recipient, b.Resource, b.Operation, b.CapabilityID, b.CapabilityVersion,
			b.CanonicalizerVersion, b.PolicyVersion) &&
		validDigest(b.ParamsSHA256) && validDigest(b.ProjectionSHA256) && validDigest(b.DataLabelsSHA256) &&
		((b.ApprovalRequired && validText(b.ApprovalJTI)) || (!b.ApprovalRequired && b.ApprovalJTI == ""))
}

// ComputeDataLabelsSHA256 hashes strictly increasing labels as a JCS array.
func ComputeDataLabelsSHA256(labels []string) (string, error) {
	for i, label := range labels {
		if label == "" || !utf8.ValidString(label) || (i > 0 && labels[i-1] >= label) {
			return "", ErrInvalidToken
		}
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

type executionProofClaims struct {
	Purpose              string          `json:"purpose"`
	Domain               string          `json:"domain"`
	IAT                  *int64          `json:"iat"`
	EXP                  *int64          `json:"exp"`
	JTI                  string          `json:"jti"`
	Aud                  json.RawMessage `json:"aud"`
	ProtocolVersion      *uint32         `json:"protocol_version"`
	BusinessLine         string          `json:"business_line"`
	EndUser              string          `json:"end_user"`
	SessionID            string          `json:"session_id"`
	ExecID               string          `json:"exec_id"`
	EffectID             string          `json:"effect_id"`
	AdapterID            string          `json:"adapter_id"`
	ReceiverID           string          `json:"receiver_id"`
	Recipient            string          `json:"recipient"`
	Resource             string          `json:"resource"`
	Operation            string          `json:"operation"`
	CapabilityID         string          `json:"capability_id"`
	CapabilityVersion    string          `json:"capability_version"`
	CanonicalizerVersion string          `json:"canonicalizer_version"`
	ParamsSHA256         string          `json:"params_sha256"`
	ProjectionSHA256     string          `json:"projection_sha256"`
	PolicyVersion        string          `json:"policy_version"`
	DataLabelsSHA256     string          `json:"data_labels_sha256"`
	DispatchEpoch        *uint64         `json:"dispatch_epoch"`
	DeliveryNo           *uint64         `json:"delivery_no"`
	SessionSeq           *uint64         `json:"session_seq"`
	RevocationEpoch      *uint64         `json:"revocation_epoch"`
	DeadlineSeconds      *int64          `json:"deadline_seconds"`
	DeadlineNanos        *int32          `json:"deadline_nanos"`
	ApprovalRequired     *bool           `json:"approval_required"`
	ApprovalJTI          *string         `json:"approval_jti"`
}

func (c executionProofClaims) matches(b ExecutionProofBinding) bool {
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
		c.DeadlineNanos != nil && int(*c.DeadlineNanos) == b.Deadline.Nanosecond() &&
		c.ApprovalRequired != nil && *c.ApprovalRequired == b.ApprovalRequired && c.ApprovalJTI != nil && *c.ApprovalJTI == b.ApprovalJTI
}

// VerifyExecutionProof verifies the signature, all delivery claims and the exact deadline.
func (v *StaticVerifier) VerifyExecutionProof(token, domain string, b ExecutionProofBinding) (TokenLifetime, error) {
	if !validText(domain) || !b.valid() {
		return TokenLifetime{}, ErrInvalidToken
	}
	raw, err := v.verifySignature(token, domain, PurposeExecutionProof)
	if err != nil {
		return TokenLifetime{}, err
	}
	var c executionProofClaims
	if decodeStrictObject(raw, &c) != nil || c.Purpose != PurposeExecutionProof || c.Domain != domain ||
		!validText(c.JTI) || c.IAT == nil || c.EXP == nil || !c.matches(b) {
		return TokenLifetime{}, ErrInvalidToken
	}
	aud, ok := parseAudience(c.Aud)
	if !ok || len(aud) != 1 || aud[0] != b.Audience || *c.EXP > b.Deadline.Unix() {
		return TokenLifetime{}, ErrInvalidToken
	}
	issued, expires := time.Unix(*c.IAT, 0), time.Unix(*c.EXP, 0)
	now := v.now()
	if issued.IsZero() || now.Before(issued) || !expires.After(issued) || expires.Sub(issued) > v.executionMaxTTL {
		return TokenLifetime{}, ErrInvalidToken
	}
	if !now.Before(expires) {
		return TokenLifetime{}, ErrExecutionExpired
	}
	return TokenLifetime{JTI: c.JTI, IssuedAt: issued, ExpiresAt: expires}, nil
}

// VerifyExecutionProof checks an execution proof against a fresh public key snapshot.
func (v *JWKSVerifier) VerifyExecutionProof(token, domain string, b ExecutionProofBinding) (TokenLifetime, error) {
	return v.VerifyExecutionProofContext(context.Background(), token, domain, b)
}

// VerifyExecutionProofContext checks an execution proof against a fresh public key snapshot, propagating ctx on refresh.
func (v *JWKSVerifier) VerifyExecutionProofContext(ctx context.Context, token, domain string, b ExecutionProofBinding) (TokenLifetime, error) {
	snap, err := v.snapshotFor(ctx, token)
	if err != nil {
		return TokenLifetime{}, err
	}
	return snap.VerifyExecutionProof(token, domain, b)
}
